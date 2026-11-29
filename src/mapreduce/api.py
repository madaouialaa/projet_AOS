"""Interface publique du moteur : ``run_analysis`` (contrat, section 9).

Appelée par main.py, l'interface web et les benchmarks. Ne lève jamais
d'exception pour une erreur d'entrée ou d'exécution : elle renvoie un
dictionnaire avec ``status == "error"`` et un message explicite.
Seule l'interruption clavier (Ctrl+C) est propagée, après arrêt propre.
"""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Optional

from .logging_config import setup_logging
from .mapper import WORKLOADS
from .master import Master
from .metrics import PhaseTimer, RunMetrics
from .monitor import Monitor
from .partitioner import make_tasks
from .reducer import reduce_all
from .sequential import run_sequential
from .shuffle import group_by_key, split_for_reduce
from .worker import FAULT_KINDS

log = logging.getLogger("mapreduce.api")

TASKS_PER_WORKER = 2  # plus de tâches que de workers : meilleur équilibrage, reprises moins coûteuses


class InputError(Exception):
    def __init__(self, kind: str, message: str):
        super().__init__(message)
        self.kind, self.message = kind, message


def _validate(input_path, mode, workers, timeout, max_retries, workload, fault_plan) -> None:
    if not isinstance(input_path, (str, Path)) or not str(input_path).strip():
        raise InputError("invalid_argument", "Le chemin du fichier d'entrée est manquant.")
    if mode not in ("sequential", "parallel"):
        raise InputError("invalid_argument", f"Mode inconnu : {mode!r} (attendu : 'sequential' ou 'parallel').")
    if isinstance(workers, bool) or not isinstance(workers, int) or workers < 1:
        raise InputError("invalid_argument", "Le nombre de workers doit être un entier supérieur ou égal à 1.")
    if timeout is not None and (isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0):
        raise InputError("invalid_argument", "Le délai (timeout) doit être un nombre de secondes strictement positif.")
    if isinstance(max_retries, bool) or not isinstance(max_retries, int) or max_retries < 0:
        raise InputError("invalid_argument", "Le nombre de reprises doit être un entier positif ou nul.")
    if workload not in WORKLOADS:
        raise InputError("invalid_argument", f"Workload inconnu : {workload!r} (choix : {', '.join(WORKLOADS)}).")
    if fault_plan and mode == "sequential":
        raise InputError("invalid_argument", "Les pannes simulées ne s'appliquent qu'en mode parallèle.")
    for tid, spec in (fault_plan or {}).items():
        if isinstance(tid, bool) or not isinstance(tid, int) or tid < 0:
            raise InputError("invalid_argument", f"Numéro de tâche invalide pour une panne simulée : {tid!r}.")
        if not (isinstance(spec, tuple) and len(spec) == 2 and spec[0] in FAULT_KINDS):
            raise InputError("invalid_argument", f"Panne simulée invalide pour la tâche {tid} : {spec!r}.")
        if isinstance(spec[1], bool) or not isinstance(spec[1], int) or spec[1] < 0:
            raise InputError("invalid_argument",
                             f"Panne simulée invalide pour la tâche {tid} : le nombre de tentatives doit être un entier positif ou nul.")
        if spec[0] == "hang" and timeout is None:
            raise InputError("invalid_argument",
                             "La panne « hang » bloque la tâche : indiquez un délai (timeout), sinon l'analyse ne se terminerait jamais.")


def _read_records(path: Path) -> list[str]:
    if not path.exists():
        raise InputError("file_not_found", f"Fichier introuvable : {path}")
    if not path.is_file():
        raise InputError("invalid_argument", f"Ce chemin n'est pas un fichier : {path}")
    try:
        with open(path, encoding="utf-8-sig") as handle:
            records = [line.strip() for line in handle if line.strip()]
    except PermissionError:
        raise InputError("permission_error", f"Permission refusée pour lire le fichier : {path}") from None
    except UnicodeDecodeError:
        raise InputError("decode_error", f"Le fichier contient des caractères illisibles (UTF-8 attendu) : {path}") from None
    except OSError as exc:
        raise InputError("unreadable", f"Fichier illisible : {path} ({exc.strerror})") from None
    if not records:
        raise InputError("empty_input", f"Le fichier est vide (aucun enregistrement) : {path}")
    return records


def _response(status, mode, workers, results, metrics: RunMetrics, errors) -> dict:
    return {"status": status, "mode": mode, "workers": workers, "results": results,
            "metrics": metrics.to_dict(), "errors": errors}


def run_analysis(input_path, mode: str = "parallel", workers: int = 1, timeout: Optional[float] = None,
                 max_retries: int = 2, workload: str = "security", fault_plan: Optional[dict] = None) -> dict:
    """Exécute l'analyse et renvoie le dictionnaire du contrat.

    Paramètres du contrat : input_path, mode, workers, timeout, max_retries.
    Paramètres additionnels (facultatifs, compatibles) :
      workload   : "security" (défaut) ou "generic" ;
      fault_plan : {task_id: ("exception"|"crash"|"hang", nb_tentatives_en_échec)}
                   pour tester les pannes (tests et démonstration).
    """
    setup_logging()
    metrics = RunMetrics()
    effective_workers = 1 if mode == "sequential" else workers
    try:
        _validate(input_path, mode, workers, timeout, max_retries, workload, fault_plan)
        timer = PhaseTimer()
        records = _read_records(Path(input_path))
        metrics.num_records = len(records)
        log.info("Analyse : %s (%d enregistrements), mode=%s, workers=%s", input_path, len(records), mode, effective_workers)

        if mode == "sequential":
            metrics.num_tasks = 1
            results = run_sequential(records, workload, timer)
        else:
            tasks = make_tasks(records, workers * TASKS_PER_WORKER)
            metrics.num_tasks = len(tasks)
            effective_workers = min(workers, len(tasks))
            unknown = sorted(set(fault_plan or {}) - {tid for tid, _ in tasks})
            if unknown:
                raise InputError("invalid_argument",
                                 f"Panne simulée sur une tâche inexistante : {', '.join(map(str, unknown))} "
                                 f"(tâches disponibles : 0 à {len(tasks) - 1}).")
            master = Master(tasks, workload, workers, timeout, max_retries, fault_plan, Monitor())
            with timer.phase("map"):
                outcome = master.run()  # rend la main une fois toutes les tâches validées ou abandonnées
            metrics.retries, metrics.failed_tasks = outcome.retries, outcome.failed_tasks
            if outcome.failed_tasks:
                _fill_times(metrics, timer)
                log.error("Analyse interrompue : %d tâche(s) abandonnée(s)", outcome.failed_tasks)
                return _response("error", mode, effective_workers, {}, metrics, outcome.errors)
            with timer.phase("shuffle"):
                groups = split_for_reduce(group_by_key(outcome.outputs), workers)
            with timer.phase("reduce"):
                results = reduce_all(groups)
            _fill_times(metrics, timer)
            ordered = dict(sorted(results.items(), key=lambda kv: (-kv[1], kv[0])))
            log.info("Analyse terminée en %.4f s : %d clés", metrics.total_time_s, len(ordered))
            return _response("ok", mode, effective_workers, ordered, metrics, outcome.errors)

        _fill_times(metrics, timer)
        ordered = dict(sorted(results.items(), key=lambda kv: (-kv[1], kv[0])))
        log.info("Analyse terminée en %.4f s : %d clés", metrics.total_time_s, len(ordered))
        return _response("ok", mode, effective_workers, ordered, metrics, [])
    except InputError as exc:
        log.error("Entrée invalide : %s", exc.message)
        return _response("error", mode, effective_workers, {}, metrics,
                         [{"task_id": None, "type": exc.kind, "message": exc.message}])
    except Exception:  # dernier filet : jamais de trace brute côté appelant
        log.exception("Erreur interne du moteur")
        return _response("error", mode, effective_workers, {}, metrics,
                         [{"task_id": None, "type": "internal_error",
                           "message": "Erreur interne du moteur (détails dans les journaux)."}])


def _fill_times(metrics: RunMetrics, timer: PhaseTimer) -> None:
    metrics.map_time_s = timer.durations.get("map", 0.0)
    metrics.shuffle_time_s = timer.durations.get("shuffle", 0.0)
    metrics.reduce_time_s = timer.durations.get("reduce", 0.0)
    metrics.total_time_s = timer.total()

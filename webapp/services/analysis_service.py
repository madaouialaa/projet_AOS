"""Service d'analyse : prépare les données pour l'interface web.

Rôle de ce fichier
------------------
* appeler le moteur UNIQUEMENT via ``mapreduce.api.run_analysis`` ;
* appliquer le seuil d'alerte (le moteur ne le connaît pas) ;
* traduire les erreurs techniques en français simple ;
* fabriquer le journal des événements affiché dans l'interface.

La logique MapReduce (map, shuffle, reduce) n'est JAMAIS réécrite ici.
Si le moteur n'est pas encore branché, un mode démonstration renvoie des
données FICTIVES, uniquement pour tester l'interface.
"""
from __future__ import annotations

import logging
import math
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

# --------------------------------------------------------------------------
# Connexion au moteur
# --------------------------------------------------------------------------
try:
    from mapreduce.api import run_analysis as _engine_run  # type: ignore

    ENGINE_CONNECTED = True
except Exception as exc:  # moteur absent ou cassé : on bascule sur la démo
    _engine_run = None
    ENGINE_CONNECTED = False
    logger.warning("Moteur MapReduce non branché (%s). Mode démonstration actif.", exc)

SOURCE_ENGINE = "Moteur MapReduce connecté"
SOURCE_DEMO = "Mode démonstration (moteur non branché)"

LOG_EXTENSIONS = {".log", ".csv"}  # sample_records.txt (exemple A B A C) est volontairement exclu
MIN_WORKERS, MAX_WORKERS = 1, 8
MIN_THRESHOLD, MAX_THRESHOLD = 1, 1000
MAX_RETRIES = 2
# Délai maximal par tâche (secondes), réglable sans toucher au code.
TIMEOUT = float(os.environ.get("ANALYSIS_TIMEOUT") or 30)


def _demo_run_analysis(input_path, mode, workers, timeout=None, max_retries=2):
    """Remplaçant FICTIF du moteur, pour tester l'interface seulement.

    Ne lit pas le fichier et ne calcule rien : il renvoie un exemple fixe
    qui respecte le contrat de ``run_analysis``.
    """
    sequential = mode == "sequential"
    used = 1 if sequential else workers
    scale = 1.0 if sequential else 0.45
    return {
        "status": "ok",
        "mode": mode,
        "workers": used,
        "results": {
            "192.168.1.10": 9, "10.0.0.7": 5, "172.16.4.21": 3,
            "203.0.113.45": 2, "198.51.100.8": 1,
        },
        "metrics": {
            "total_time_s": 0.180 * scale, "map_time_s": 0.110 * scale,
            "shuffle_time_s": 0.030 * scale, "reduce_time_s": 0.040 * scale,
            "num_records": 120, "num_tasks": 1 if sequential else used,
            "retries": 0, "failed_tasks": 0,
        },
        "errors": [],
    }


def _engine():
    return _engine_run if ENGINE_CONNECTED else _demo_run_analysis


def source_label() -> str:
    return SOURCE_ENGINE if ENGINE_CONNECTED else SOURCE_DEMO


# --------------------------------------------------------------------------
# Fichiers de journaux
# --------------------------------------------------------------------------
def list_logs(log_dir: Path) -> list[str]:
    """Noms des fichiers de journaux disponibles (liste blanche)."""
    if not log_dir.is_dir():
        return []
    return sorted(p.name for p in log_dir.iterdir()
                  if p.is_file() and p.suffix.lower() in LOG_EXTENSIONS)


class InputError(Exception):
    """Erreur de saisie, déjà rédigée pour l'utilisateur."""

    def __init__(self, message: str, advice: str):
        super().__init__(message)
        self.message, self.advice = message, advice


@dataclass
class Params:
    filename: str
    path: Path
    mode: str
    workers: int
    threshold: int


def _validate(payload: dict[str, Any], log_dir: Path) -> Params:
    """Vérifie ce que l'utilisateur a choisi. Seuls les fichiers du dossier
    de journaux sont acceptés : aucun chemin libre n'est jamais utilisé."""
    filename = str(payload.get("filename") or "")
    if filename not in list_logs(log_dir):
        raise InputError(
            "Le fichier choisi est introuvable.",
            "Vérifiez qu'il est bien dans le dossier des journaux, puis choisissez-le "
            "à nouveau dans la liste « Source ».")

    mode = payload.get("mode")
    if mode not in ("sequential", "parallel"):
        raise InputError("Le mode choisi n'est pas reconnu.",
                         "Dans « Exécution », choisissez « Parallèle » ou « Séquentiel ».")

    try:
        workers = int(payload.get("workers", 4))
        threshold = int(payload.get("threshold", 3))
    except (TypeError, ValueError):
        raise InputError("Un des nombres saisis n'est pas valide.",
                         "Utilisez des nombres entiers, par exemple 4 workers et un seuil de 3.")
    if not MIN_WORKERS <= workers <= MAX_WORKERS:
        raise InputError(f"Le nombre de workers doit être entre {MIN_WORKERS} et {MAX_WORKERS}.",
                         "Choisissez 4 si vous hésitez : c'est la valeur conseillée.")
    if not MIN_THRESHOLD <= threshold <= MAX_THRESHOLD:
        raise InputError(f"Le seuil d'alerte doit être entre {MIN_THRESHOLD} et {MAX_THRESHOLD} échecs.",
                         "Choisissez 3 si vous hésitez : c'est la valeur conseillée.")

    return Params(filename, log_dir / filename, mode, 1 if mode == "sequential" else workers, threshold)


# --------------------------------------------------------------------------
# Seuil d'alerte (appliqué ici, pas dans le moteur)
# --------------------------------------------------------------------------
def _plural(n: int, one: str, many: str) -> str:
    return f"{n} {one if n < 2 else many}"


def classify(count: int, threshold: int) -> tuple[str, str, str, str]:
    """Renvoie (niveau, libellé, message complet, détail court) pour une adresse IP.

    Le vocabulaire reste prudent : dépasser le seuil est une raison de vérifier
    l'adresse, pas une preuve d'activité malveillante.
    """
    limit = _plural(threshold, "échec", "échecs")
    if count > threshold:  # « dépasse » = strictement au-dessus du seuil
        return ("check", "À vérifier", f"À vérifier : dépasse le seuil de {limit}",
                f"Dépasse le seuil de {limit}")
    if count >= max(1, math.ceil(threshold / 2)):
        near = "Atteint le seuil" if count == threshold else "Proche du seuil"
        return ("watch", "À surveiller", f"À surveiller : {near.lower()} de {limit}",
                f"{near} de {limit}")
    return "ok", "Normal", "Normal", ""


def _build_records(results: dict[str, Any], threshold: int) -> list[dict[str, Any]]:
    rows = []
    for ip, raw_count in results.items():
        count = int(raw_count)
        level, label, message, detail = classify(count, threshold)
        rows.append({"ip": str(ip), "count": count, "level": level, "label": label,
                     "message": message, "detail": detail, "is_alert": level == "check"})
    rows.sort(key=lambda r: (-r["count"], r["ip"]))
    return rows


# --------------------------------------------------------------------------
# Erreurs en français simple
# --------------------------------------------------------------------------
_ERROR_RULES = [
    (("invalid_argument",),
     "Un paramètre de l'analyse n'est pas valide.",
     "Vérifiez le mode, le nombre de workers et le seuil, puis relancez l'analyse."),
    (("filenotfound", "file_not_found", "not found", "no such file", "introuvable"),
     "Le fichier de journaux est introuvable.",
     "Vérifiez qu'il est dans le dossier des journaux, puis choisissez-le dans la liste « Source »."),
    (("empty", "vide"),
     "Le fichier choisi est vide.",
     "Choisissez un autre fichier dans la liste « Source » : celui-ci ne contient aucune ligne à lire."),
    (("timeout", "timed out", "délai"),
     "L'analyse a pris trop de temps et a été arrêtée.",
     "Essayez le mode « Séquentiel » ou un fichier plus petit."),
    (("permission", "access denied"),
     "Le programme n'a pas le droit de lire ce fichier.",
     "Copiez le fichier dans le dossier des journaux ou changez ses droits de lecture."),
    (("unicode", "decode", "encoding"),
     "Le fichier contient des caractères que le programme ne sait pas lire.",
     "Enregistrez le fichier au format texte UTF-8, puis réessayez."),
    (("crash", "brutalement"),
     "Un processus de calcul s'est arrêté de façon inattendue.",
     "Relancez l'analyse. Si cela se répète, essayez le mode séquentiel."),
    (("max_retries", "abandonn"),
     "Une partie du calcul a échoué malgré plusieurs nouvelles tentatives.",
     "Relancez l'analyse, ou essayez le mode séquentiel."),
    (("parse", "format", "malformed", "invalid"),
     "Certaines lignes du fichier n'ont pas la forme attendue.",
     "Vérifiez que chaque ligne est un vrai journal de connexion, ou essayez un autre fichier."),
]
_DEFAULT_ERROR = ("Une étape de l'analyse a rencontré un problème.",
                  "Relancez l'analyse. Si le problème revient, essayez un autre fichier.")


def _friendly_error(err: dict[str, Any]) -> dict[str, str]:
    """Traduit une erreur du moteur. Le détail technique va dans les logs du
    serveur, jamais à l'écran."""
    logger.error("Erreur moteur : %s", err)
    haystack = f"{err.get('type', '')} {err.get('message', '')}".lower()
    message, advice = next(((m, a) for keys, m, a in _ERROR_RULES
                            if any(k in haystack for k in keys)), _DEFAULT_ERROR)
    return {"task_id": str(err.get("task_id", "")), "message": message, "advice": advice}


def _error_response(message: str, advice: str, errors: list | None = None) -> dict[str, Any]:
    return {"status": "error", "source_type": source_label(),
            "message": message, "advice": advice, "errors": errors or []}


# --------------------------------------------------------------------------
# Journal des événements
# --------------------------------------------------------------------------
def _seconds(value: float) -> str:
    return f"{value:.3f}".replace(".", ",") + " s"


def _build_events(p: Params, m: dict, summary: dict, errors: list[dict], workers: int) -> list[dict[str, str]]:
    mode = "séquentiel" if p.mode == "sequential" else f"parallèle, {_plural(workers, 'worker', 'workers')}"
    events = [
        {"level": "info", "text": f"Fichier : {p.filename}"},
        {"level": "info", "text": f"Mode {mode}"},
        {"level": "info", "text": f"{_plural(int(m.get('num_records', 0)), 'enregistrement lu', 'enregistrements lus')}, "
                                  f"{_plural(int(m.get('num_tasks', 0)), 'tâche', 'tâches')}"},
    ]
    if m.get("retries"):
        events.append({"level": "warn", "text": f"{_plural(int(m['retries']), 'reprise', 'reprises')} de tâche"})
    for e in errors:
        events.append({"level": "error", "text": f"{e['message']} {e['advice']}"})
    if summary["alert_count"]:
        events.append({"level": "warn", "text": f"{_plural(summary['alert_count'], 'adresse à vérifier', 'adresses à vérifier')} "
                       f"(seuil : {_plural(p.threshold, 'échec', 'échecs')})"})
    events.append({"level": "done", "text": f"Analyse terminée en {_seconds(float(m.get('total_time_s', 0)))}"})
    return events


# --------------------------------------------------------------------------
# Point d'entrée utilisé par Flask
# --------------------------------------------------------------------------
def analyze(payload: dict[str, Any], log_dir: Path) -> dict[str, Any]:
    """Valide la demande, appelle le moteur, puis prépare la réponse JSON."""
    try:
        p = _validate(payload, log_dir)
    except InputError as exc:
        return _error_response(exc.message, exc.advice)

    kwargs: dict[str, Any] = {"input_path": str(p.path), "mode": p.mode, "workers": p.workers,
                              "timeout": TIMEOUT, "max_retries": MAX_RETRIES}

    try:
        raw = _engine()(**kwargs)
    except Exception:
        logger.exception("Le moteur a levé une exception")
        msg, advice = _DEFAULT_ERROR
        return _error_response(msg, advice)

    if not isinstance(raw, dict):
        logger.error("Réponse du moteur inattendue : %r", raw)
        return _error_response(*_DEFAULT_ERROR)

    errors = [_friendly_error(e) for e in raw.get("errors") or []]
    metrics = raw.get("metrics") or {}

    if raw.get("status") != "ok":
        first = errors[0] if errors else {"message": _DEFAULT_ERROR[0], "advice": _DEFAULT_ERROR[1]}
        return _error_response(first["message"], first["advice"], errors)

    if int(metrics.get("num_records", 0)) == 0:
        return _error_response("Le fichier choisi est vide : aucune ligne n'a pu être lue.",
                               "Choisissez un autre fichier dans la liste « Source ».")

    records = _build_records(raw.get("results") or {}, p.threshold)
    summary = {
        "total_failed": sum(r["count"] for r in records),
        "unique_ips": len(records),
        "alert_count": sum(r["is_alert"] for r in records),
    }
    workers = int(raw.get("workers", p.workers))
    return {
        "status": "ok",
        "source_type": source_label(),
        "mode": raw.get("mode", p.mode),
        "workers": workers,
        "threshold": p.threshold,
        "metrics": metrics,
        "summary": summary,
        "records": records,
        "events": _build_events(p, metrics, summary, errors, workers),
        "errors": errors,
    }

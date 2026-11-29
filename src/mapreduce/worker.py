"""Processus worker : reçoit une tâche, exécute Map, renvoie le résultat.

Communication avec le Master par deux files multiprocessing.Queue propres à
ce worker (tâches en entrée, messages en sortie). Messages envoyés :
    ("ready",   None,    None,    pid)
    ("started", task_id, attempt, pid)
    ("done",    task_id, attempt, pairs, durée_s)
    ("error",   task_id, attempt, type_exception, message)
Le worker ne modifie jamais de structure partagée.
"""
from __future__ import annotations

import logging
import os
import signal
import time
from time import perf_counter

from .logging_config import setup_logging
from .mapper import get_mapper

FAULT_KINDS = ("exception", "crash", "hang")


def map_records(records, mapper):
    """Applique le mapper à chaque enregistrement (partagé avec le mode séquentiel)."""
    return [pair for pair in (mapper(r) for r in records) if pair is not None]


def combine_pairs(pairs):
    totals: dict[str, int] = {}
    for key, value in pairs:
        totals[key] = totals.get(key, 0) + value
    return list(totals.items())


def _inject_fault(fault: str | None, task_id: int) -> None:
    """Pannes simulées, uniquement pour les tests et la démonstration."""
    if fault == "exception":
        raise RuntimeError(f"erreur simulée dans la tâche {task_id}")
    if fault == "crash":
        os._exit(70)  # arrêt brutal du processus, sans nettoyage
    if fault == "hang":
        time.sleep(3600)  # tâche bloquée : le Master doit détecter le dépassement de délai


def worker_main(slot_id: int, task_queue, result_queue, workload: str) -> None:
    signal.signal(signal.SIGINT, signal.SIG_IGN)  # l'arrêt est piloté par le Master
    setup_logging()
    log = logging.getLogger("mapreduce.worker")
    pid = os.getpid()
    mapper = get_mapper(workload)
    log.info("worker %d prêt (PID %d)", slot_id, pid)
    result_queue.put(("ready", None, None, pid))
    while True:
        task = task_queue.get()
        if task is None:
            log.info("worker %d : demande d'arrêt reçue", slot_id)
            break
        task_id, attempt, records, fault = task
        result_queue.put(("started", task_id, attempt, pid))
        start = perf_counter()
        try:
            _inject_fault(fault, task_id)
            pairs = combine_pairs(map_records(records, mapper))
        except Exception as exc:  # signalé au Master, jamais silencieux
            log.error("worker %d : tâche %d en erreur : %s", slot_id, task_id, exc)
            result_queue.put(("error", task_id, attempt, type(exc).__name__, str(exc)))
            continue
        result_queue.put(("done", task_id, attempt, pairs, perf_counter() - start))

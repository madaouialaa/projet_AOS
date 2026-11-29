"""Monitoring interne : événements des workers et des tâches.

Le Master appelle ce module à chaque événement important ; il journalise
(démarrage/arrêt des workers, début/fin des tâches, erreurs) et conserve
quelques statistiques utiles pour l'analyse des performances.
"""
from __future__ import annotations

import logging

log = logging.getLogger("mapreduce.monitor")


class Monitor:
    def __init__(self) -> None:
        self.task_durations: dict[int, float] = {}
        self.worker_pids: dict[int, list[int]] = {}
        self.failure_log: list[tuple[int, int, str]] = []

    def worker_started(self, slot: int, pid: int) -> None:
        self.worker_pids.setdefault(slot, []).append(pid)
        log.info("worker %d créé (PID %d)", slot, pid)

    def worker_stopped(self, slot: int, pid: int, exitcode) -> None:
        log.info("worker %d arrêté (PID %d, code de retour %s)", slot, pid, exitcode)

    def task_assigned(self, task_id: int, attempt: int, slot: int, size: int) -> None:
        log.info("tâche %d (tentative %d, %d enregistrements) -> worker %d", task_id, attempt, size, slot)

    def task_done(self, task_id: int, attempt: int, duration: float, pairs: int) -> None:
        self.task_durations[task_id] = duration
        log.info("tâche %d terminée (tentative %d) en %.4f s, %d paires", task_id, attempt, duration, pairs)

    def task_failed(self, task_id: int, attempt: int, kind: str, message: str) -> None:
        self.failure_log.append((task_id, attempt, kind))
        log.warning("tâche %d en échec (tentative %d, %s) : %s", task_id, attempt, kind, message)

    def summary(self) -> str:
        if not self.task_durations:
            return "aucune tâche terminée"
        d = self.task_durations.values()
        return f"{len(self.task_durations)} tâches, durée min/max : {min(d):.4f}/{max(d):.4f} s"

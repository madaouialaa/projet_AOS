"""Master : planifie les tâches Map, supervise les workers, gère les pannes.

Principes
---------
* Un worker = un processus (multiprocessing.Process) avec SES deux files
  (tâches / messages). Si un worker meurt, seules ses files sont jetées : les
  autres workers ne sont jamais bloqués par une file corrompue.
* Ordonnancement dynamique : une tâche à la fois par worker libre.
* Panne (processus mort), erreur (exception) ou dépassement de délai : la
  tâche est remise en file, au plus ``max_retries`` fois.
* Une tâche n'est validée qu'une seule fois (pas de double comptage) : tout
  message d'une tentative périmée est ignoré.
* Précédence : ``run()`` ne rend la main qu'une fois TOUTES les tâches
  validées ou définitivement abandonnées ; Shuffle/Reduce ne commencent
  qu'ensuite.
* Arrêt propre (fin normale, erreur ou Ctrl+C) : demande d'arrêt aux workers,
  attente, puis terminaison forcée des récalcitrants, libération des files.
"""
from __future__ import annotations

import logging
import multiprocessing as mp
import os
import queue
import sys
import time
from collections import deque
from dataclasses import dataclass

from .monitor import Monitor
from .worker import worker_main

log = logging.getLogger("mapreduce.master")

POLL_S = 0.002          # pause quand aucun message n'est disponible
SHUTDOWN_GRACE_S = 2.0  # délai accordé aux workers pour s'arrêter d'eux-mêmes


def default_start_method() -> str:
    """fork sous Linux (démarrage rapide), spawn ailleurs ; réglable par MAPREDUCE_START_METHOD."""
    return os.environ.get("MAPREDUCE_START_METHOD") or ("fork" if sys.platform.startswith("linux") else "spawn")


@dataclass
class Slot:
    slot_id: int
    process: object = None
    task_queue: object = None
    result_queue: object = None
    current: tuple | None = None      # (task_id, attempt) en cours
    started_at: float | None = None   # instant de début d'exécution (accusé du worker)
    assigned_at: float | None = None
    ready_at: float | None = None


@dataclass
class MapOutcome:
    outputs: list        # paires Map de chaque tâche réussie, dans l'ordre des task_id
    errors: list         # [{"task_id", "type", "message"}]
    retries: int
    failed_tasks: int


class Master:
    def __init__(self, tasks, workload, workers, timeout=None, max_retries=2, fault_plan=None, monitor=None):
        self.tasks = dict(tasks)
        self.workload = workload
        self.workers = workers
        self.timeout = timeout
        self.max_retries = max_retries
        self.fault_plan = fault_plan or {}
        self.monitor = monitor or Monitor()
        self.ctx = mp.get_context(default_start_method())
        self.slots: list[Slot] = []
        self.pending: deque[int] = deque(sorted(self.tasks))
        self.attempts = {tid: 0 for tid in self.tasks}
        self.done: dict[int, list] = {}
        self.failed: set[int] = set()
        self.errors: list[dict] = []
        self.retries = 0

    # ------------------------------------------------------------------
    def run(self) -> MapOutcome:
        if not self.tasks:
            return MapOutcome([], [], 0, 0)
        log.info("Master : %d tâches, %d workers, délai=%s, reprises max=%d",
                 len(self.tasks), min(self.workers, len(self.tasks)), self.timeout, self.max_retries)
        try:
            self.slots = [Slot(i) for i in range(min(self.workers, len(self.tasks)))]
            for slot in self.slots:
                self._spawn(slot)
            while len(self.done) + len(self.failed) < len(self.tasks):
                self._assign()
                self._collect()
                self._supervise()
        except KeyboardInterrupt:
            log.warning("Interruption (Ctrl+C) : arrêt propre des workers")
            raise
        finally:
            self._shutdown()
        log.info("Master : phase Map terminée (%s)", self.monitor.summary())
        return MapOutcome([self.done[t] for t in sorted(self.done)], self.errors, self.retries, len(self.failed))

    # ------------------------------------------------------------------ workers
    def _spawn(self, slot: Slot) -> None:
        slot.task_queue, slot.result_queue = self.ctx.Queue(), self.ctx.Queue()
        slot.process = self.ctx.Process(
            target=worker_main, args=(slot.slot_id, slot.task_queue, slot.result_queue, self.workload),
            name=f"mr-worker-{slot.slot_id}", daemon=True)
        slot.process.start()
        slot.current = slot.started_at = slot.assigned_at = slot.ready_at = None
        self.monitor.worker_started(slot.slot_id, slot.process.pid)

    def _kill(self, slot: Slot) -> None:
        proc = slot.process
        if proc.is_alive():
            proc.terminate()
            proc.join(1.0)
            if proc.is_alive():
                proc.kill()
                proc.join(1.0)
        self.monitor.worker_stopped(slot.slot_id, proc.pid, proc.exitcode)
        for q in (slot.task_queue, slot.result_queue):
            q.cancel_join_thread()
            q.close()

    def _respawn(self, slot: Slot) -> None:
        self._kill(slot)
        self._spawn(slot)

    def _shutdown(self) -> None:
        """Arrêt propre : demande d'arrêt, attente, puis terminaison forcée."""
        for slot in self.slots:
            if slot.process is not None and slot.process.is_alive():
                try:
                    slot.task_queue.put(None)
                except (OSError, ValueError):
                    pass
        deadline = time.monotonic() + SHUTDOWN_GRACE_S
        for slot in self.slots:
            if slot.process is None:
                continue
            slot.process.join(max(0.0, deadline - time.monotonic()))
            self._kill(slot)  # no-op si déjà arrêté ; force sinon ; libère les files
        self.slots = []
        log.info("Master : tous les workers sont arrêtés")

    # ------------------------------------------------------------------ boucle
    def _assign(self) -> None:
        for slot in self.slots:
            if slot.current is None and self.pending:
                tid = self.pending.popleft()
                self.attempts[tid] += 1
                attempt = self.attempts[tid]
                slot.current, slot.started_at, slot.assigned_at = (tid, attempt), None, time.monotonic()
                self.monitor.task_assigned(tid, attempt, slot.slot_id, len(self.tasks[tid]))
                slot.task_queue.put((tid, attempt, self.tasks[tid], self._fault_for(tid, attempt)))

    def _fault_for(self, tid: int, attempt: int):
        kind, times = self.fault_plan.get(tid, (None, 0))
        return kind if attempt <= times else None

    def _collect(self) -> None:
        got_message = False
        for slot in self.slots:
            try:
                msg = slot.result_queue.get_nowait()
            except queue.Empty:
                continue
            got_message = True
            self._handle(slot, msg)
        if not got_message:
            time.sleep(POLL_S)

    def _handle(self, slot: Slot, msg: tuple) -> None:
        kind, tid, attempt = msg[0], msg[1], msg[2]
        if kind == "ready":
            slot.ready_at = time.monotonic()
            return
        if slot.current != (tid, attempt) or tid in self.done or tid in self.failed:
            log.warning("message périmé ignoré (tâche %d, tentative %d, %s)", tid, attempt, kind)
            return
        if kind == "started":
            slot.started_at = time.monotonic()
        elif kind == "done":
            self.done[tid] = msg[3]
            slot.current = slot.started_at = slot.assigned_at = None
            self.monitor.task_done(tid, attempt, msg[4], len(msg[3]))
        elif kind == "error":
            slot.current = slot.started_at = slot.assigned_at = None
            self._task_failed(tid, attempt, "task_error", f"{msg[3]} : {msg[4]}")

    def _supervise(self) -> None:
        now = time.monotonic()
        for slot in self.slots:
            if not slot.process.is_alive():
                self._worker_died(slot)
            elif self.timeout is not None and slot.current is not None:
                since = self._running_since(slot)
                if since is not None and now - since > self.timeout:
                    tid, attempt = slot.current
                    self._respawn(slot)
                    self._task_failed(tid, attempt, "timeout", f"délai de {self.timeout} s dépassé")

    @staticmethod
    def _running_since(slot: Slot):
        if slot.started_at is not None:
            return slot.started_at
        if slot.ready_at is None or slot.assigned_at is None:
            return None
        return max(slot.ready_at, slot.assigned_at)

    def _worker_died(self, slot: Slot) -> None:
        slot.process.join(0.5)
        code, current = slot.process.exitcode, slot.current
        self._respawn(slot)
        if current is None:
            log.warning("worker %d inactif arrêté (code %s) : remplacé", slot.slot_id, code)
        else:
            self._task_failed(current[0], current[1], "worker_crash",
                              f"le processus worker s'est arrêté brutalement (code {code})")

    def _task_failed(self, tid: int, attempt: int, kind: str, message: str) -> None:
        limit = self.max_retries + 1
        self.errors.append({"task_id": tid, "type": kind, "message": f"{message} (tentative {attempt}/{limit})"})
        self.monitor.task_failed(tid, attempt, kind, message)
        if attempt < limit:
            self.retries += 1
            self.pending.append(tid)
            log.warning("tâche %d remise en file (nouvelle tentative)", tid)
        else:
            self.failed.add(tid)
            self.errors.append({"task_id": tid, "type": "max_retries_exceeded",
                                "message": f"tâche {tid} abandonnée après {attempt} tentatives"})
            log.error("tâche %d abandonnée après %d tentatives", tid, attempt)

"""Mesures de temps (chronométrage monotone) et métriques d'une exécution."""
from __future__ import annotations

import time
from contextlib import contextmanager
from dataclasses import asdict, dataclass


class PhaseTimer:
    """Mesure la durée des phases avec time.perf_counter (horloge monotone)."""

    def __init__(self) -> None:
        self._t0 = time.perf_counter()
        self.durations: dict[str, float] = {}

    @contextmanager
    def phase(self, name: str):
        start = time.perf_counter()
        try:
            yield
        finally:
            self.durations[name] = self.durations.get(name, 0.0) + time.perf_counter() - start

    def total(self) -> float:
        return time.perf_counter() - self._t0


@dataclass
class RunMetrics:
    """Métriques exposées dans le contrat d'interface (section 9)."""

    total_time_s: float = 0.0
    map_time_s: float = 0.0
    shuffle_time_s: float = 0.0
    reduce_time_s: float = 0.0
    num_records: int = 0
    num_tasks: int = 0
    retries: int = 0
    failed_tasks: int = 0

    def to_dict(self) -> dict:
        data = asdict(self)
        for key, value in data.items():
            if isinstance(value, float):
                data[key] = round(value, 6)
        return data

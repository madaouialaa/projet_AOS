"""Exécution séquentielle de référence : même calcul, sans parallélisme."""
from __future__ import annotations

from .mapper import get_mapper
from .metrics import PhaseTimer
from .reducer import reduce_all
from .shuffle import group_by_key, split_for_reduce
from .worker import map_records


def run_sequential(records: list[str], workload: str, timer: PhaseTimer) -> dict[str, int]:
    """Map -> Shuffle -> Reduce dans le processus courant ; renvoie {clé: total}."""
    mapper = get_mapper(workload)
    with timer.phase("map"):
        pairs = map_records(records, mapper)
    with timer.phase("shuffle"):
        groups = split_for_reduce(group_by_key([pairs]), 1)
    with timer.phase("reduce"):
        return reduce_all(groups)

"""Phase Reduce : additionne les valeurs associées à une même clé."""
from __future__ import annotations

from typing import Iterable


def reduce_key(key: str, values: Iterable[int]) -> tuple[str, int]:
    return key, sum(values)


def reduce_group(group: dict[str, list[int]]) -> dict[str, int]:
    """Réduit un groupe de clés (une tâche Reduce locale)."""
    return dict(reduce_key(k, v) for k, v in group.items())


def reduce_all(groups: Iterable[dict[str, list[int]]]) -> dict[str, int]:
    """Exécute tous les groupes Reduce et fusionne les résultats (clés disjointes)."""
    results: dict[str, int] = {}
    for group in groups:
        results.update(reduce_group(group))
    return results

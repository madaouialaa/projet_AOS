"""Phase Shuffle : regroupement par clé puis redistribution vers les tâches Reduce."""
from __future__ import annotations

import zlib
from typing import Iterable

Pair = tuple[str, int]


def group_by_key(map_outputs: Iterable[Iterable[Pair]]) -> dict[str, list[int]]:
    """Regroupe les paires de tous les workers : clé -> [valeurs]. Gère le cas vide."""
    grouped: dict[str, list[int]] = {}
    for pairs in map_outputs:
        for key, value in pairs:
            grouped.setdefault(key, []).append(value)
    return grouped


def split_for_reduce(grouped: dict[str, list[int]], num_groups: int) -> list[dict[str, list[int]]]:
    """Redistribue les clés en ``num_groups`` groupes Reduce.

    La clé détermine le groupe (crc32, stable d'une exécution à l'autre,
    contrairement à hash() de Python) : une même clé n'est jamais coupée.
    """
    n = max(1, num_groups)
    groups: list[dict[str, list[int]]] = [{} for _ in range(n)]
    for key in sorted(grouped):
        groups[zlib.crc32(key.encode("utf-8")) % n][key] = grouped[key]
    return groups

"""Découpage des enregistrements en tâches, sans perte ni doublon."""
from __future__ import annotations


def partition(records: list[str], num_parts: int) -> list[list[str]]:
    """Découpe en au plus ``num_parts`` blocs contigus dont les tailles diffèrent d'au plus 1."""
    if num_parts < 1:
        raise ValueError("num_parts doit être >= 1")
    if not records:
        return []
    n = min(num_parts, len(records))
    base, extra = divmod(len(records), n)
    chunks, start = [], 0
    for i in range(n):
        size = base + (1 if i < extra else 0)
        chunks.append(records[start:start + size])
        start += size
    return chunks


def make_tasks(records: list[str], num_tasks: int) -> list[tuple[int, list[str]]]:
    """Associe un identifiant de tâche à chaque bloc : [(task_id, enregistrements), ...]."""
    return list(enumerate(partition(records, num_tasks)))

"""Phase Map : transforme un enregistrement en paire (clé, 1)."""
from __future__ import annotations

from typing import Callable, Optional

from .workloads import security_logs

Pair = tuple[str, int]


def map_record(record: str) -> Optional[Pair]:
    """Mapper générique : un enregistrement non vide devient (enregistrement, 1)."""
    record = record.strip()
    if not record:
        return None
    return record, 1


_MAPPERS: dict[str, Callable[[str], Optional[Pair]]] = {
    "generic": map_record,
    "security": security_logs.map_record,
}
WORKLOADS = tuple(_MAPPERS)


def get_mapper(name: str) -> Callable[[str], Optional[Pair]]:
    try:
        return _MAPPERS[name]
    except KeyError:
        raise ValueError(f"Workload inconnu : {name!r} (choix : {', '.join(WORKLOADS)})") from None

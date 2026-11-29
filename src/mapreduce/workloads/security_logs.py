"""Workload cybersécurité : comptage des échecs d'authentification par IP.

Format d'une ligne :  ``FAILED 192.168.1.10`` ou ``SUCCESS 192.168.1.30``.
Seules les lignes FAILED avec une adresse IP valide produisent une paire.
"""
from __future__ import annotations

import ipaddress
from typing import Optional

Pair = tuple[str, int]


def map_record(line: str) -> Optional[Pair]:
    """Extrait (adresse IP, 1) d'une ligne d'échec ; None pour toute autre ligne."""
    parts = line.split()
    if len(parts) < 2 or parts[0].upper() != "FAILED":
        return None
    try:
        ip = ipaddress.ip_address(parts[1])
    except ValueError:
        return None  # adresse invalide : la ligne est ignorée
    return str(ip), 1

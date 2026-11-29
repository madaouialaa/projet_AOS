"""Configuration centralisée des journaux techniques.

Chaque ligne contient : date, niveau, PID, nom du module et message.
Les identifiants de tâche et de worker figurent dans les messages.
Niveau réglable : variable d'environnement MAPREDUCE_LOG_LEVEL (INFO par défaut).
"""
from __future__ import annotations

import logging
import os
import sys

LOG_FORMAT = "%(asctime)s %(levelname)s [pid=%(process)d] %(name)s: %(message)s"


def setup_logging(level: str | None = None) -> logging.Logger:
    """Configure le logger « mapreduce » (idempotent, sûr dans les workers)."""
    logger = logging.getLogger("mapreduce")
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(logging.Formatter(LOG_FORMAT))
        logger.addHandler(handler)
        logger.propagate = False
    logger.setLevel((level or os.environ.get("MAPREDUCE_LOG_LEVEL", "INFO")).upper())
    return logger

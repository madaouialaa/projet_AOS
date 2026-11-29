"""Mini-framework MapReduce local (module AOS).

Point d'entrée public : ``run_analysis`` (voir ``api.py``).
"""
from .api import run_analysis

__all__ = ["run_analysis"]
__version__ = "1.0.0"

"""Configuration pytest : rend le paquet « mapreduce » importable depuis tests/."""
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "src"))
os.environ.setdefault("MAPREDUCE_LOG_LEVEL", "CRITICAL")  # tests silencieux

import pytest  # noqa: E402


@pytest.fixture
def sample_log():
    return str(ROOT / "examples" / "sample_auth.log")


@pytest.fixture
def make_log(tmp_path):
    """Crée un fichier de journaux temporaire : make_log(["FAILED 1.2.3.4", ...])."""
    def _make(lines, name="test.log"):
        path = tmp_path / name
        path.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
        return str(path)
    return _make

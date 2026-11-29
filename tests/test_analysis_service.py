import inspect

import pytest

from webapp.services import analysis_service as svc


@pytest.fixture
def log_dir(tmp_path):
    (tmp_path / "a.log").write_text("FAILED 1.2.3.4\nFAILED 1.2.3.4\nSUCCESS 5.6.7.8\n", encoding="utf-8")
    (tmp_path / "notes.txt").write_text("x\n", encoding="utf-8")
    return tmp_path


def payload(**changes):
    base = {"filename": "a.log", "mode": "parallel", "workers": 2, "threshold": 1}
    base.update(changes)
    return base


@pytest.mark.parametrize("count,threshold,level", [
    (4, 3, "check"), (3, 3, "watch"), (2, 3, "watch"), (1, 3, "ok"), (1, 1, "watch"), (2, 1, "check"),
])
def test_classify(count, threshold, level):
    assert svc.classify(count, threshold)[0] == level


def test_list_logs_is_a_whitelist(log_dir):
    assert svc.list_logs(log_dir) == ["a.log"]


@pytest.mark.parametrize("name", ["../a.log", "notes.txt", "absent.log", ""])
def test_unlisted_file_is_refused(log_dir, name):
    res = svc.analyze(payload(filename=name), log_dir)
    assert res["status"] == "error" and "introuvable" in res["message"]


@pytest.mark.parametrize("changes", [
    {"workers": 0}, {"workers": 9}, {"threshold": 0}, {"threshold": 1001}, {"threshold": "abc"}, {"mode": "turbo"},
])
def test_invalid_parameters_are_refused(log_dir, changes):
    assert svc.analyze(payload(**changes), log_dir)["status"] == "error"


def test_analyze_ok(log_dir):
    res = svc.analyze(payload(), log_dir)
    assert res["status"] == "ok"
    assert [(r["ip"], r["count"], r["level"]) for r in res["records"]] == [("1.2.3.4", 2, "check")]
    assert res["workers"] == 2 and res["summary"]["alert_count"] == 1


def test_engine_receives_a_timeout(log_dir, monkeypatch):
    seen = {}

    def fake_engine(**kwargs):
        seen.update(kwargs)
        return {"status": "error", "errors": [{"task_id": None, "type": "invalid_argument", "message": "x"}]}

    monkeypatch.setattr(svc, "_engine", lambda: fake_engine)
    res = svc.analyze(payload(), log_dir)
    assert svc.TIMEOUT > 0 and seen["timeout"] == svc.TIMEOUT
    assert res["message"] == "Un paramètre de l'analyse n'est pas valide."


@pytest.mark.parametrize("err,expected", [
    ({"type": "file_not_found", "message": "Fichier introuvable : x"}, "introuvable"),
    ({"type": "empty_input", "message": "Le fichier est vide"}, "vide"),
    ({"type": "timeout", "message": "délai de 1 s dépassé"}, "trop de temps"),
    ({"type": "worker_crash", "message": "le processus worker s'est arrêté brutalement"}, "inattendue"),
])
def test_friendly_errors(err, expected):
    assert expected in svc._friendly_error(err)["message"]


def test_advice_uses_interface_vocabulary():
    source = inspect.getsource(svc)
    for word in ("ouvrier", "Pas à pas", "« Rapide »", "étape 1", "étape 2"):
        assert word not in source

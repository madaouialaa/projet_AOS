"""Scénarios de panne : worker défaillant, délai dépassé, reprises, arrêt propre."""
import multiprocessing

import pytest

from mapreduce.api import run_analysis

LINES = [f"FAILED 10.0.0.{i % 5}" for i in range(200)]


@pytest.fixture
def log_path(make_log):
    return make_log(LINES)


@pytest.fixture
def expected(log_path):
    return run_analysis(log_path, "sequential", 1)["results"]


@pytest.mark.parametrize("kind", ["exception", "crash"])
def test_failed_worker_is_retried_and_result_unchanged(log_path, expected, kind):
    res = run_analysis(log_path, "parallel", 2, max_retries=2, fault_plan={0: (kind, 1)})
    assert res["status"] == "ok"
    assert res["results"] == expected          # aucune perte, aucun double comptage
    assert res["metrics"]["retries"] == 1 and res["metrics"]["failed_tasks"] == 0
    assert res["errors"] and res["errors"][0]["task_id"] == 0


def test_timeout_then_retry_succeeds(log_path, expected):
    res = run_analysis(log_path, "parallel", 2, timeout=0.5, max_retries=1, fault_plan={1: ("hang", 1)})
    assert res["status"] == "ok" and res["results"] == expected
    assert res["errors"][0]["type"] == "timeout"
    assert res["metrics"]["retries"] == 1


def test_timeout_every_attempt_reports_expired_task(log_path):
    res = run_analysis(log_path, "parallel", 2, timeout=0.3, max_retries=1, fault_plan={0: ("hang", 5)})
    assert res["status"] == "error"
    types = [e["type"] for e in res["errors"]]
    assert types.count("timeout") == 2 and "max_retries_exceeded" in types
    assert res["metrics"]["failed_tasks"] == 1
    assert res["results"] == {}                 # pas de résultat partiel présenté comme final


def test_max_retries_respected(log_path):
    res = run_analysis(log_path, "parallel", 2, max_retries=2, fault_plan={0: ("exception", 10)})
    assert res["status"] == "error"
    attempts = [e for e in res["errors"] if e["type"] == "task_error"]
    assert len(attempts) == 3                   # 1 tentative + 2 reprises
    assert res["metrics"]["retries"] == 2 and res["metrics"]["failed_tasks"] == 1


def test_zero_retries_fails_immediately(log_path):
    res = run_analysis(log_path, "parallel", 2, max_retries=0, fault_plan={0: ("crash", 1)})
    assert res["status"] == "error" and res["metrics"]["retries"] == 0


def test_two_faulty_tasks_same_run(log_path, expected):
    res = run_analysis(log_path, "parallel", 3, max_retries=2,
                       fault_plan={0: ("crash", 1), 2: ("exception", 2)})
    assert res["status"] == "ok" and res["results"] == expected
    assert res["metrics"]["retries"] == 3


def test_clean_shutdown_after_failures(log_path):
    run_analysis(log_path, "parallel", 4, timeout=0.3, max_retries=1, fault_plan={0: ("hang", 5), 1: ("crash", 5)})
    assert multiprocessing.active_children() == []

import pytest

from mapreduce.api import run_analysis
from mapreduce.master import Master, Slot
from mapreduce.partitioner import make_tasks
from mapreduce.worker import combine_pairs

LINES = [f"FAILED 10.0.0.{i % 5}" for i in range(200)]


@pytest.fixture
def log_path(make_log):
    return make_log(LINES)


def _error_types(res):
    return [e["type"] for e in res["errors"]]


def test_hang_without_timeout_is_refused(log_path):
    res = run_analysis(log_path, "parallel", 2, fault_plan={0: ("hang", 1)})
    assert res["status"] == "error" and _error_types(res) == ["invalid_argument"]
    assert "timeout" in res["errors"][0]["message"]


def test_fault_on_unknown_task_is_refused(log_path):
    res = run_analysis(log_path, "parallel", 2, fault_plan={99: ("crash", 1)})
    assert res["status"] == "error" and _error_types(res) == ["invalid_argument"]
    assert "99" in res["errors"][0]["message"]


@pytest.mark.parametrize("plan", [
    {0: ("crash", -1)}, {0: ("crash", "1")}, {-1: ("crash", 1)}, {"0": ("crash", 1)}, {0: ("boom", 1)},
])
def test_invalid_fault_plan(log_path, plan):
    res = run_analysis(log_path, "parallel", 2, fault_plan=plan)
    assert res["status"] == "error" and _error_types(res) == ["invalid_argument"]


def test_fault_plan_refused_in_sequential(log_path):
    res = run_analysis(log_path, "sequential", 1, fault_plan={0: ("crash", 1)})
    assert res["status"] == "error" and _error_types(res) == ["invalid_argument"]


def test_combine_pairs_sums_by_key():
    assert sorted(combine_pairs([("A", 1), ("B", 1), ("A", 1)])) == [("A", 2), ("B", 1)]
    assert combine_pairs([]) == []


def test_worker_output_is_combined():
    outcome = Master(make_tasks(LINES, 2), "security", 2).run()
    for pairs in outcome.outputs:
        keys = [key for key, _ in pairs]
        assert len(keys) == len(set(keys)) == 5
    assert sum(value for pairs in outcome.outputs for _, value in pairs) == len(LINES)


def test_timeout_clock_starts_when_ready_worker_has_the_task():
    slot = Slot(0, assigned_at=10.0)
    assert Master._running_since(slot) is None
    slot.ready_at = 12.0
    assert Master._running_since(slot) == 12.0
    slot.ready_at = 5.0
    assert Master._running_since(slot) == 10.0
    slot.started_at = 20.0
    assert Master._running_since(slot) == 20.0

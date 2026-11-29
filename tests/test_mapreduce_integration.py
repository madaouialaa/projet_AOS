import pytest

from mapreduce.api import run_analysis

EXPECTED_SAMPLE = {"192.168.1.10": 3, "192.168.1.20": 2}
METRIC_KEYS = {"total_time_s", "map_time_s", "shuffle_time_s", "reduce_time_s",
               "num_records", "num_tasks", "retries", "failed_tasks"}


def test_sample_sequential(sample_log):
    res = run_analysis(sample_log, "sequential", 1)
    assert res["status"] == "ok"
    assert res["results"] == EXPECTED_SAMPLE  # 192.168.1.30 (SUCCESS) absent
    assert res["workers"] == 1 and res["errors"] == []
    assert set(res["metrics"]) == METRIC_KEYS


@pytest.mark.parametrize("workers", [1, 2, 3, 4, 8])
def test_sample_parallel_any_worker_count(sample_log, workers):
    res = run_analysis(sample_log, "parallel", workers)
    assert res["status"] == "ok"
    assert res["results"] == EXPECTED_SAMPLE
    assert res["workers"] == min(workers, res["metrics"]["num_records"])


def test_workers_reports_processes_actually_used(sample_log):
    res = run_analysis(sample_log, "parallel", 8)
    assert res["metrics"]["num_records"] == 6
    assert res["workers"] == 6


def test_parallel_equals_sequential_on_larger_file(make_log):
    lines = [f"{'FAILED' if i % 3 else 'SUCCESS'} 10.0.{i % 7}.{i % 13}" for i in range(3000)]
    path = make_log(lines)
    seq = run_analysis(path, "sequential", 1)
    for w in (1, 2, 4):
        par = run_analysis(path, "parallel", w)
        assert par["results"] == seq["results"], f"résultats différents avec {w} workers"
        assert par["metrics"]["num_records"] == seq["metrics"]["num_records"] == 3000
        assert sum(par["results"].values()) == sum(1 for l in lines if l.startswith("FAILED"))


def test_generic_workload(tmp_path):
    f = tmp_path / "r.txt"
    f.write_text("A\nB\nA\nC\nB\nA\n")
    for mode in ("sequential", "parallel"):
        res = run_analysis(str(f), mode, 2, workload="generic")
        assert res["results"] == {"A": 3, "B": 2, "C": 1}


def test_no_failure_in_file_gives_empty_result(make_log):
    path = make_log(["SUCCESS 1.2.3.4", "SUCCESS 5.6.7.8"])
    for mode in ("sequential", "parallel"):
        res = run_analysis(path, mode, 2)
        assert res["status"] == "ok" and res["results"] == {}


def test_missing_file_explicit_error():
    res = run_analysis("/chemin/inexistant.log", "parallel", 2)
    assert res["status"] == "error"
    assert res["errors"][0]["type"] == "file_not_found"
    assert "introuvable" in res["errors"][0]["message"].lower()


def test_empty_file(make_log):
    res = run_analysis(make_log([]), "parallel", 2)
    assert res["status"] == "error" and res["errors"][0]["type"] == "empty_input"


def test_unreadable_encoding(tmp_path):
    f = tmp_path / "bin.log"
    f.write_bytes(b"\xff\xfe\x00\x80\x81")
    assert run_analysis(str(f), "sequential", 1)["errors"][0]["type"] == "decode_error"


@pytest.mark.parametrize("kwargs", [
    {"mode": "turbo"}, {"workers": 0}, {"workers": "4"}, {"timeout": -1},
    {"max_retries": -1}, {"workload": "x"},
])
def test_invalid_arguments(sample_log, kwargs):
    params = {"mode": "parallel", "workers": 2}
    params.update(kwargs)
    res = run_analysis(sample_log, **params)
    assert res["status"] == "error" and res["errors"][0]["type"] == "invalid_argument"


def test_no_leftover_processes(sample_log):
    import multiprocessing
    run_analysis(sample_log, "parallel", 4)
    assert multiprocessing.active_children() == []

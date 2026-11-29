import pytest

from mapreduce.partitioner import make_tasks, partition


@pytest.mark.parametrize("n_records,n_parts", [(1, 1), (6, 4), (10, 3), (7, 7), (3, 10), (1000, 8)])
def test_no_loss_no_duplicate_order_kept(n_records, n_parts):
    records = [f"r{i}" for i in range(n_records)]
    chunks = partition(records, n_parts)
    assert [r for c in chunks for r in c] == records
    assert len(chunks) == min(n_parts, n_records)


def test_balanced_load():
    sizes = [len(c) for c in partition(list(range(10)), 3)]
    assert max(sizes) - min(sizes) <= 1


def test_empty_input_gives_no_task():
    assert partition([], 4) == []


def test_invalid_part_count():
    with pytest.raises(ValueError):
        partition(["a"], 0)


def test_tasks_have_ids():
    tasks = make_tasks(["a", "b", "c"], 2)
    assert [t[0] for t in tasks] == [0, 1]

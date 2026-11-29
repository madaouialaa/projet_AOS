from mapreduce.shuffle import group_by_key, split_for_reduce


def test_same_key_grouped_across_workers():
    worker1 = [("A", 1), ("B", 1)]
    worker2 = [("A", 1), ("A", 1), ("C", 1)]
    assert group_by_key([worker1, worker2]) == {"A": [1, 1, 1], "B": [1], "C": [1]}


def test_empty_intermediate_results():
    assert group_by_key([]) == {}
    assert group_by_key([[], []]) == {}
    assert split_for_reduce({}, 3) == [{}, {}, {}]


def test_split_keeps_every_key_exactly_once():
    grouped = {f"10.0.0.{i}": [1] * i for i in range(1, 40)}
    groups = split_for_reduce(grouped, 4)
    merged = {}
    for g in groups:
        assert not set(g) & set(merged)  # une clé n'est jamais dans deux groupes
        merged.update(g)
    assert merged == grouped


def test_split_is_deterministic():
    grouped = {k: [1] for k in "ABCDEFGH"}
    assert split_for_reduce(grouped, 3) == split_for_reduce(grouped, 3)


def test_split_minimum_one_group():
    assert len(split_for_reduce({"A": [1]}, 0)) == 1

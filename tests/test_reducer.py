from mapreduce.reducer import reduce_all, reduce_group, reduce_key


def test_reduce_key_sums_values():
    assert reduce_key("A", [1, 1, 1]) == ("A", 3)
    assert reduce_key("C", [1]) == ("C", 1)


def test_reduce_group_several_lists():
    assert reduce_group({"A": [1, 1, 1], "B": [1, 1], "C": [1]}) == {"A": 3, "B": 2, "C": 1}


def test_reduce_empty():
    assert reduce_group({}) == {}
    assert reduce_all([{}, {}]) == {}


def test_reduce_all_merges_groups():
    assert reduce_all([{"A": [1, 1]}, {"B": [1]}]) == {"A": 2, "B": 1}

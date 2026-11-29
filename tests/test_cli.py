import argparse

import pytest

from main import parse_fault


def test_parse_fault_with_count():
    assert parse_fault("0:crash:2") == (0, ("crash", 2))


def test_parse_fault_default_count():
    assert parse_fault("3:exception") == (3, ("exception", 1))


@pytest.mark.parametrize("text", ["0", "0:crash:1:2", "a:crash", "0:crash:x"])
def test_parse_fault_invalid(text):
    with pytest.raises(argparse.ArgumentTypeError):
        parse_fault(text)

from mapreduce.mapper import get_mapper, map_record
from mapreduce.workloads.security_logs import map_record as security_map


def test_generic_valid_record():
    assert map_record("A") == ("A", 1)
    assert map_record("  B  ") == ("B", 1)


def test_generic_empty_line():
    assert map_record("") is None
    assert map_record("   ") is None


def test_security_failed_line():
    assert security_map("FAILED 192.168.1.10") == ("192.168.1.10", 1)
    assert security_map("failed 10.0.0.1") == ("10.0.0.1", 1)


def test_security_success_and_noise_ignored():
    assert security_map("SUCCESS 192.168.1.30") is None
    assert security_map("FAILED") is None
    assert security_map("FAILED not-an-ip") is None
    assert security_map("") is None


def test_security_ipv6():
    assert security_map("FAILED 2001:db8::1") == ("2001:db8::1", 1)


def test_unknown_workload():
    import pytest
    with pytest.raises(ValueError):
        get_mapper("inconnu")

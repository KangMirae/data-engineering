# tests/test_sql_batch_merge.py
from datetime import datetime, timezone

from pipeline.sql_merge import (
    merge_bank_domain,
    merge_non_sensitive_domain,
    merge_one_item_into_state,
    parse_iso_datetime,
)


def test_merge_non_sensitive_null_does_not_clobber():
    existing = {"city": "Madrid"}
    incoming = {"city": None, "address": "Calle 1"}
    out = merge_non_sensitive_domain(existing, incoming)
    assert out["city"] == "Madrid"
    assert out["address"] == "Calle 1"


def test_merge_bank_first_iban():
    merged, conflicts = merge_bank_domain({}, {"iban": "ES1234567890"}, "m1")
    assert merged["iban"] == "ES1234567890"
    assert conflicts == []


def test_merge_bank_iban_conflict():
    merged, conflicts = merge_bank_domain(
        {"iban": "ES1111111111"},
        {"iban": "ES2222222222"},
        "m2",
    )
    assert merged["iban"] == "ES1111111111"
    assert len(conflicts) == 1
    assert conflicts[0]["field_name"] == "iban"


def test_merge_bank_salary_conflict():
    merged, conflicts = merge_bank_domain(
        {"salary": 50000.0},
        {"salary": 60000.0},
        "m3",
    )
    assert merged["salary"] == 50000.0
    assert any(c["field_name"] == "salary" for c in conflicts)


def test_recency_skips_older_personal_domain():
    t_new = datetime(2026, 5, 5, 12, 0, tzinfo=timezone.utc)
    t_old = datetime(2026, 5, 5, 10, 0, tzinfo=timezone.utc)
    state = {
        "passport": "AB12",
        "personal_data": {"name": "Ana"},
        "source_timestamps": {"personal_data": t_new.isoformat().replace("+00:00", "Z")},
    }
    serialized = {"personal_data": {"name": "Other", "email": "x@y.com"}}
    ev = merge_one_item_into_state(state, serialized, t_old, "oldmongo")
    assert ev == []
    assert state["personal_data"]["name"] == "Ana"
    assert "email" not in state["personal_data"]


def test_parse_iso_datetime():
    s = "2026-05-05T10:00:00Z"
    dt = parse_iso_datetime(s)
    assert dt is not None
    assert dt.tzinfo is not None

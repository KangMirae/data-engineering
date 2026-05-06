"""Prometheus metric names, Mongo URI builder, and observability helpers."""

import pytest
from prometheus_client import REGISTRY, generate_latest

import pipeline.processor  # noqa: F401 — registers default REGISTRY counters

from core.database import mongo_uri_from_env


def test_prometheus_counter_names_in_exposition_format():
    """Counters are exported with the ``_total`` suffix in Prometheus text format."""
    blob = generate_latest(REGISTRY)
    for needle in (
        b"messages_processed_total",
        b"identity_resolution_success_total",
        b"reconciliation_runs_total",
        b"reconciliation_stale_pending_promoted_total",
        b"reconciliation_cross_store_repaired_total",
        b"reprocess_batches_total",
    ):
        assert needle in blob


def test_mongo_uri_unauthenticated(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("MONGO_USER", raising=False)
    monkeypatch.delenv("MONGO_PASSWORD", raising=False)
    monkeypatch.setenv("MONGO_HOST", "mongo")
    monkeypatch.setenv("MONGO_PORT", "27017")
    assert mongo_uri_from_env() == "mongodb://mongo:27017/"


def test_mongo_uri_with_auth_source(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MONGO_USER", "root")
    monkeypatch.setenv("MONGO_PASSWORD", "example")
    monkeypatch.setenv("MONGO_HOST", "mongo")
    monkeypatch.setenv("MONGO_PORT", "27017")
    monkeypatch.setenv("MONGO_AUTH_SOURCE", "admin")
    assert mongo_uri_from_env() == (
        "mongodb://root:example@mongo:27017/?authSource=admin"
    )

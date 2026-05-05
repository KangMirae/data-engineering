import pytest
from django.contrib.auth import get_user_model
from django.test import Client
from django.urls import reverse

from hr_system.reprocessing import OrphanReprocessingService, ReprocessSummary


User = get_user_model()


class _DummyService:
    def __init__(self):
        self.selected_called_with = None
        self.filtered_called_with = None

    def list_orphans(self, **kwargs):
        return [
            {
                "id": "507f1f77bcf86cd799439011",
                "domain": "location",
                "orphan_type": "soft_orphan",
                "orphan_reason": "no_matching_record",
                "retry_count": 1,
                "created_at": None,
                "entity_masked": "a*** g*****",
            }
        ]

    def reprocess_selected(self, mongo_ids):
        self.selected_called_with = mongo_ids
        return ReprocessSummary(selected_count=len(mongo_ids), matched_count=len(mongo_ids))

    def reprocess_filtered(self, **kwargs):
        self.filtered_called_with = kwargs
        return ReprocessSummary(selected_count=3, orphan_count=1, matched_count=2)


@pytest.fixture
def staff_client(db):
    u = User.objects.create_user("staff", password="pass12345", is_staff=True)
    c = Client()
    c.force_login(u)
    return c


@pytest.fixture
def non_staff_client(db):
    u = User.objects.create_user("viewer", password="pass12345", is_staff=False)
    c = Client()
    c.force_login(u)
    return c


@pytest.mark.django_db
def test_dashboard_shows_orphan_panel(monkeypatch, staff_client):
    svc = _DummyService()
    monkeypatch.setattr("hr_system.views.OrphanReprocessingService", lambda: svc)
    r = staff_client.get(reverse("hr-dashboard"))
    assert r.status_code == 200
    body = r.content.decode("utf-8")
    assert "Orphan reprocessing (Mongo source)" in body
    assert "507f1f77bcf86cd799439011" in body


@pytest.mark.django_db
def test_reprocess_selected_staff_only(monkeypatch, non_staff_client):
    svc = _DummyService()
    monkeypatch.setattr("hr_system.views.OrphanReprocessingService", lambda: svc)
    r = non_staff_client.post(
        reverse("hr-reprocess-orphans-selected"),
        {"mongo_ids": ["507f1f77bcf86cd799439011"]},
    )
    assert r.status_code == 403


@pytest.mark.django_db
def test_reprocess_selected_invokes_service(monkeypatch, staff_client):
    svc = _DummyService()
    monkeypatch.setattr("hr_system.views.OrphanReprocessingService", lambda: svc)
    r = staff_client.post(
        reverse("hr-reprocess-orphans-selected"),
        {"mongo_ids": ["507f1f77bcf86cd799439011", "507f1f77bcf86cd799439012"]},
    )
    assert r.status_code == 302
    assert svc.selected_called_with == ["507f1f77bcf86cd799439011", "507f1f77bcf86cd799439012"]


@pytest.mark.django_db
def test_reprocess_filtered_invokes_service_with_filters(monkeypatch, staff_client):
    svc = _DummyService()
    monkeypatch.setattr("hr_system.views.OrphanReprocessingService", lambda: svc)
    r = staff_client.post(
        reverse("hr-reprocess-orphans-filtered"),
        {
            "orphan_reason": "no_matching_record",
            "domain": "location",
            "created_from": "2026-05-01",
            "created_to": "2026-05-05",
        },
    )
    assert r.status_code == 302
    assert svc.filtered_called_with == {
        "orphan_reason": "no_matching_record",
        "domain": "location",
        "created_from": "2026-05-01",
        "created_to": "2026-05-05",
        "limit": 500,
    }


def test_reprocess_docs_increments_retry_and_updates_status(monkeypatch):
    svc = OrphanReprocessingService.__new__(OrphanReprocessingService)

    calls = {"inc": 0, "update": [], "flush": 0}

    class MongoStub:
        collection = type("C", (), {"update_one": staticmethod(lambda *args, **kwargs: None)})

        @staticmethod
        def increment_retry_count(_mid):
            calls["inc"] += 1

        @staticmethod
        def update_processing(mongo_id, **kwargs):
            calls["update"].append((mongo_id, kwargs))

        @staticmethod
        def get_processing_status(_mid):
            return "matched"

    class SqlStub:
        @staticmethod
        def enqueue_save(*_args, **_kwargs):
            return None

        @staticmethod
        def flush_all():
            calls["flush"] += 1
            return None

    class AccStub:
        @staticmethod
        def classify_fragment(payload):
            return {"personal_data": payload}

        @staticmethod
        def process_fragment(_payload):
            return "AB123456"

        @staticmethod
        def get_serialized_state(_passport):
            return {"passport": "AB123456", "personal_data": {"name": "Ana"}}

    svc.mongo = MongoStub()
    svc.sql = SqlStub()
    svc.accumulator = AccStub()

    monkeypatch.setattr("hr_system.reprocessing.validate_classified_buckets", lambda _b: (True, None))
    monkeypatch.setattr("hr_system.reprocessing._apply_sql_flush_results", lambda *_a, **_k: None)
    monkeypatch.setattr(
        "hr_system.reprocessing._normalized_bridge_fields",
        lambda _payload: ("AB123456", "ana", None),
    )
    monkeypatch.setattr("hr_system.reprocessing.infer_domain", lambda _payload: "personal")

    doc = {
        "_id": "507f1f77bcf86cd799439011",
        "payload": {"passport": "AB123456", "name": "Ana"},
        "created_at": None,
    }
    out = svc._reprocess_docs([doc])
    assert out.selected_count == 1
    assert out.matched_count == 1
    assert calls["inc"] == 1
    assert any(x[1].get("processing_status") == "pending" for x in calls["update"])
    assert calls["flush"] == 1


def test_reprocess_docs_reconciles_pending_to_conflict_after_flush(monkeypatch):
    svc = OrphanReprocessingService.__new__(OrphanReprocessingService)

    calls = {"inc": 0, "flush": 0, "status_calls": 0}

    class MongoStub:
        collection = type("C", (), {"update_one": staticmethod(lambda *args, **kwargs: None)})

        @staticmethod
        def increment_retry_count(_mid):
            calls["inc"] += 1

        @staticmethod
        def update_processing(_mongo_id, **_kwargs):
            return None

        @staticmethod
        def get_processing_status(_mid):
            calls["status_calls"] += 1
            # First read (before flush_all): pending, second read (after flush_all): conflict.
            return "pending" if calls["status_calls"] == 1 else "conflict"

    class SqlStub:
        @staticmethod
        def enqueue_save(*_args, **_kwargs):
            return None

        @staticmethod
        def flush_all():
            calls["flush"] += 1
            return None

    class AccStub:
        @staticmethod
        def classify_fragment(payload):
            return {"personal_data": payload}

        @staticmethod
        def process_fragment(_payload):
            return "AB123456"

        @staticmethod
        def get_serialized_state(_passport):
            return {"passport": "AB123456", "personal_data": {"name": "Ana"}}

    svc.mongo = MongoStub()
    svc.sql = SqlStub()
    svc.accumulator = AccStub()

    monkeypatch.setattr("hr_system.reprocessing.validate_classified_buckets", lambda _b: (True, None))
    monkeypatch.setattr("hr_system.reprocessing._apply_sql_flush_results", lambda *_a, **_k: None)
    monkeypatch.setattr("hr_system.reprocessing._normalized_bridge_fields", lambda _payload: ("AB123456", "ana", None))
    monkeypatch.setattr("hr_system.reprocessing.infer_domain", lambda _payload: "personal")

    doc = {"_id": "507f1f77bcf86cd799439011", "payload": {"passport": "AB123456"}, "created_at": None}
    out = svc._reprocess_docs([doc])
    assert out.selected_count == 1
    assert out.pending_count == 0
    assert out.conflict_count == 1
    assert calls["flush"] == 1


def test_reprocess_docs_nd_now_processes_instead_of_validation_fail(monkeypatch):
    svc = OrphanReprocessingService.__new__(OrphanReprocessingService)

    class MongoStub:
        collection = type("C", (), {"update_one": staticmethod(lambda *args, **kwargs: None)})

        @staticmethod
        def increment_retry_count(_mid):
            return None

        @staticmethod
        def update_processing(_mongo_id, **_kwargs):
            return None

        @staticmethod
        def get_processing_status(_mid):
            return "matched"

    class SqlStub:
        @staticmethod
        def enqueue_save(*_args, **_kwargs):
            return None

        @staticmethod
        def flush_all():
            return None

    class AccStub:
        @staticmethod
        def classify_fragment(payload):
            return {"personal_data": payload}

        @staticmethod
        def process_fragment(_payload):
            return "AB123456"

        @staticmethod
        def get_serialized_state(_passport):
            return {"passport": "AB123456", "personal_data": {"sex": "UNKNOWN"}}

    svc.mongo = MongoStub()
    svc.sql = SqlStub()
    svc.accumulator = AccStub()

    monkeypatch.setattr("hr_system.reprocessing._apply_sql_flush_results", lambda *_a, **_k: None)
    monkeypatch.setattr("hr_system.reprocessing._normalized_bridge_fields", lambda _payload: ("AB123456", "ana", None))
    monkeypatch.setattr("hr_system.reprocessing.infer_domain", lambda _payload: "personal")
    # New policy: ND maps to UNKNOWN, so validation should pass.
    monkeypatch.setattr("hr_system.reprocessing.validate_classified_buckets", lambda _b: (True, None))

    doc = {
        "_id": "507f1f77bcf86cd799439011",
        "payload": {"passport": "AB123456", "name": "Ana", "last_name": "Garcia", "sex": ["ND"]},
        "created_at": None,
    }
    out = svc._reprocess_docs([doc])
    assert out.failed_count == 0
    assert out.matched_count == 1

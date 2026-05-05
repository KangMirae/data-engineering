import pytest
from django.contrib.auth import get_user_model
from django.test import Client
from django.urls import reverse

from hr_system.models import Employee
from hr_system.reprocessing import ReprocessSummary

User = get_user_model()


@pytest.fixture
def admin_user(db):
    return User.objects.create_superuser("admin", "admin@test.com", "adminpass")


@pytest.fixture
def admin_client(db, admin_user):
    c = Client()
    c.force_login(admin_user)
    return c


@pytest.mark.django_db
def test_employee_admin_changelist_search_change_business_fields(admin_client):
    e = Employee.objects.create(
        passport="AB123456",
        fullname="Maria Garcia",
        personal_data={"email": "maria@corp.example"},
        location_data={"city": "Seoul", "fullname": "Maria Garcia"},
        professional_data={"job": "Engineer", "company": "Corp"},
    )
    cl = reverse("admin:hr_system_employee_changelist")
    assert admin_client.get(cl).status_code == 200
    assert admin_client.get(cl, {"q": "Maria"}).status_code == 200
    assert admin_client.get(cl, {"q": "AB123"}).status_code == 200
    assert admin_client.get(cl, {"q": str(e.pk)}).status_code == 200

    ch = reverse("admin:hr_system_employee_change", args=[e.pk])
    r = admin_client.get(ch)
    assert r.status_code == 200
    body = r.content.lower()
    assert b"personal_data" in body
    assert b"location_data" in body
    assert b"professional_data" in body
    assert b"source_ids" in body


@pytest.mark.django_db
def test_admin_orphan_reprocessing_page_available(admin_client, monkeypatch):
    class _Svc:
        def count_orphans(self, **kwargs):
            return 1

        def list_orphans(self, **kwargs):
            return [
                {
                    "id": "507f1f77bcf86cd799439011",
                    "domain": "location",
                    "orphan_type": "soft_orphan",
                    "orphan_reason": "no_matching_record",
                    "entity_masked": "a*** g*****",
                    "retry_count": 0,
                    "created_at": None,
                }
            ]

        def reprocess_selected(self, mongo_ids):
            return ReprocessSummary(selected_count=len(mongo_ids), matched_count=len(mongo_ids))

        def reprocess_filtered(self, **kwargs):
            return ReprocessSummary(selected_count=1, matched_count=1)

    monkeypatch.setattr("hr_system.admin.OrphanReprocessingService", lambda: _Svc())
    r = admin_client.get(reverse("admin:hr_system_employee_orphan_reprocessing"))
    assert r.status_code == 200
    assert b"Orphan reprocessing" in r.content
    assert b"507f1f77bcf86cd799439011" in r.content


@pytest.mark.django_db
def test_admin_orphan_reprocessing_selected_action(admin_client, monkeypatch):
    calls = {"selected": None}

    class _Svc:
        def count_orphans(self, **kwargs):
            return 0

        def list_orphans(self, **kwargs):
            return []

        def reprocess_selected(self, mongo_ids):
            calls["selected"] = mongo_ids
            return ReprocessSummary(selected_count=len(mongo_ids), matched_count=len(mongo_ids))

        def reprocess_filtered(self, **kwargs):
            return ReprocessSummary()

    monkeypatch.setattr("hr_system.admin.OrphanReprocessingService", lambda: _Svc())
    r = admin_client.post(
        reverse("admin:hr_system_employee_orphan_reprocessing"),
        {"action": "selected", "mongo_ids": ["507f1f77bcf86cd799439011"]},
    )
    assert r.status_code == 302
    assert calls["selected"] == ["507f1f77bcf86cd799439011"]

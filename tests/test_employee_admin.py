import pytest
from django.contrib.auth import get_user_model
from django.test import Client
from django.urls import reverse

from hr_system.models import Employee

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

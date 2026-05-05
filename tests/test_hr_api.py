import pytest
from django.contrib.auth import get_user_model
from rest_framework.test import APIClient


@pytest.mark.django_db
def test_employees_list_requires_auth():
    client = APIClient()
    r = client.get("/api/v1/employees/")
    assert r.status_code == 403


@pytest.mark.django_db
def test_employees_list_authenticated_empty():
    User = get_user_model()
    user = User.objects.create_user("viewer", password="pass12345")
    client = APIClient()
    client.force_authenticate(user=user)
    r = client.get("/api/v1/employees/")
    assert r.status_code == 200
    assert r.data["count"] == 0


@pytest.mark.django_db
def test_employees_api_key_when_configured(monkeypatch):
    monkeypatch.setenv("HR_API_KEY", "secret-test-key")
    # Re-import permission reads env at request time
    client = APIClient()
    r = client.get("/api/v1/employees/", HTTP_X_HR_API_KEY="secret-test-key")
    assert r.status_code == 200

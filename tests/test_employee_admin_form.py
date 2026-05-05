import pytest

from hr_system.forms import EmployeeAdminForm
from hr_system.models import Employee


@pytest.mark.django_db
def test_employee_admin_form_rejects_invalid_personal_bucket():
    e = Employee.objects.create(
        passport="ZZ888777",
        fullname="Pat Lee",
        personal_data={"email": "pat@example.com"},
    )
    form = EmployeeAdminForm(
        data={
            "passport": e.passport,
            "fullname": e.fullname,
            "has_pending_conflicts": False,
            "personal_data": {"email": "not-an-email", "name": "Pat"},
            "location_data": {},
            "professional_data": {},
            "bank_data": {},
            "net_data": {},
            "unmapped_data": {},
            "source_ids": [],
            "source_timestamps": {},
        },
        instance=e,
    )
    assert form.is_valid() is False

from types import SimpleNamespace

from hr_system.masking import employee_to_safe_dict


def test_employee_safe_dict_masks_passport():
    obj = SimpleNamespace(
        id=1,
        passport="AB123456",
        fullname="Ana García",
        normalized_fullname="ana garcia",
        normalized_address="calle mayor 1",
        personal_data={"email": "ana@corp.com", "passport": "AB123456"},
        location_data={"city": "Madrid"},
        professional_data={},
        bank_data={"iban": "ES12345678901234567890", "salary": 50000},
        net_data={"IPv4": "10.0.0.1"},
        unmapped_data={},
        source_ids=["abc123"],
        source_timestamps={"personal_data": "2026-01-01T00:00:00Z"},
        has_pending_conflicts=False,
        created_at=None,
        updated_at=None,
    )
    d = employee_to_safe_dict(obj)
    assert "AB123456" not in str(d)
    assert d["passport_masked"].startswith("PAS****")
    assert d["source_ids_count"] == 1
    assert d["bank_data"].get("salary") == "[SALARY_PRESENT]"
    assert d["net_data"].get("IPv4") == "[IPv4_PRESENT]"

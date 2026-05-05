"""
Shared Pydantic validation for classified domain buckets (Kafka pipeline + Django Admin).
"""
from __future__ import annotations

from pydantic import ValidationError


def validate_classified_buckets(buckets: dict) -> tuple[bool, str | None]:
    """Validate each non-empty domain dict with its Pydantic model. Returns (ok, error_message)."""
    from core.schemas import BankData, LocationData, NetData, PersonalData, ProfessionalData

    checks: list[tuple[str, type]] = [
        ("personal_data", PersonalData),
        ("location_data", LocationData),
        ("professional_data", ProfessionalData),
        ("bank_data", BankData),
        ("net_data", NetData),
    ]
    for name, model in checks:
        data = buckets.get(name)
        if not data:
            continue
        try:
            model(**data)
        except ValidationError as e:
            return False, f"{name}: {e}"
    return True, None

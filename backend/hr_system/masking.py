"""Mask employee / conflict payloads for API and UI (AGENTS logging & privacy rules)."""

from __future__ import annotations

from typing import Any

from core.utils import mask_fullname, mask_passport, mask_pii_data


def _mask_bridge_token(value: str | None) -> str | None:
    if not value:
        return None
    s = str(value)
    if len(s) <= 4:
        return "***"
    return f"{s[:4]}***"


def employee_to_safe_dict(obj) -> dict[str, Any]:
    """Unified processed employee for API/dashboard — no raw passport / unmasked PII."""
    display_name = obj.fullname or (obj.location_data or {}).get("fullname")
    return {
        "id": obj.id,
        "passport_masked": mask_passport(obj.passport),
        "fullname_masked": mask_fullname(display_name) if display_name else None,
        "normalized_fullname_token": _mask_bridge_token(obj.normalized_fullname),
        "normalized_address_token": _mask_bridge_token(obj.normalized_address),
        "personal_data": mask_pii_data(dict(obj.personal_data or {})),
        "location_data": mask_pii_data(dict(obj.location_data or {})),
        "professional_data": mask_pii_data(dict(obj.professional_data or {})),
        "bank_data": mask_pii_data(dict(obj.bank_data or {})),
        "net_data": _mask_net(dict(obj.net_data or {})),
        "unmapped_data": mask_pii_data(dict(obj.unmapped_data or {})),
        "source_ids_count": len(obj.source_ids or []),
        "source_timestamps": dict(obj.source_timestamps or {}),
        "has_pending_conflicts": obj.has_pending_conflicts,
        "created_at": obj.created_at.isoformat() if obj.created_at else None,
        "updated_at": obj.updated_at.isoformat() if obj.updated_at else None,
    }


def _mask_net(net: dict) -> dict:
    return mask_pii_data(dict(net))


def conflict_to_safe_dict(obj) -> dict[str, Any]:
    old_v = obj.old_value
    new_v = obj.new_value
    if obj.field_name == "iban":
        old_v = _mask_iban_text(old_v)
        new_v = _mask_iban_text(new_v)
    elif obj.field_name == "salary":
        old_v = "[SALARY_PRESENT]" if old_v not in (None, "") else None
        new_v = "[SALARY_PRESENT]" if new_v not in (None, "") else None
    return {
        "id": obj.id,
        "employee_id": obj.employee_id,
        "field_name": obj.field_name,
        "old_value": old_v,
        "new_value": new_v,
        "source_mongo_id": obj.source_mongo_id,
        "source_domain": obj.source_domain,
        "status": obj.status,
        "resolution": obj.resolution,
        "created_at": obj.created_at.isoformat() if obj.created_at else None,
    }


def _mask_iban_text(v: str | None) -> str | None:
    if v is None or v == "":
        return v
    s = str(v).strip()
    if len(s) >= 8:
        return f"{s[:4]}****{s[-4:]}"
    return "****"

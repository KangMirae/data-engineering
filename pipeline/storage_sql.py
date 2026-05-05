# pipeline/storage_sql.py
import os
import sys
from pathlib import Path

from loguru import logger

from core.utils import mask_passport, normalize_address, normalize_fullname, normalize_passport

_django_ready = False


def _configure_django() -> None:
    global _django_ready
    if _django_ready:
        return
    root = Path(__file__).resolve().parents[1]
    backend_dir = root / "backend"
    for p in (str(root), str(backend_dir)):
        if p not in sys.path:
            sys.path.insert(0, p)
    os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")
    import django

    django.setup()
    _django_ready = True


def _merge_jsonb(existing: dict | None, incoming: dict | None) -> dict:
    """Shallow merge: incoming None does not clobber existing non-None."""
    out = dict(existing or {})
    for k, v in (incoming or {}).items():
        if v is None:
            continue
        cur = out.get(k)
        if cur is None:
            out[k] = v
    return out


def _append_source_id(existing_ids, mongo_id: str | None) -> list:
    if not mongo_id:
        return list(existing_ids or [])
    merged = list(existing_ids or [])
    if mongo_id not in merged:
        merged.append(mongo_id)
    return merged


class SQLStorage:
    """
    Persists Redis-assembled state into PostgreSQL employees (single-row upsert).
    Micro-batching / conflict workflow is deferred to issue #13.
    """

    def __init__(self):
        _configure_django()
        from hr_system.models import Employee

        self._Employee = Employee

    def save_entity_state(self, serialized_data: dict, *, source_mongo_id: str | None = None):
        raw_passport = serialized_data.get("passport")
        passport = normalize_passport(str(raw_passport)) if raw_passport else None
        if not passport:
            logger.warning("SQL Storage: missing passport after normalization, skip")
            return

        personal = serialized_data.get("personal_data") or {}
        location = serialized_data.get("location_data") or {}
        professional = serialized_data.get("professional_data") or {}
        bank = serialized_data.get("bank_data") or {}
        net = serialized_data.get("net_data") or {}
        unmapped = serialized_data.get("unmapped_data") or {}

        display_fullname = location.get("fullname") or professional.get("fullname")
        if not display_fullname and personal.get("name"):
            ln = personal.get("last_name") or ""
            display_fullname = f"{personal.get('name', '').strip()} {ln.strip()}".strip() or None

        norm_fn = normalize_fullname(display_fullname) if display_fullname else None
        norm_addr = normalize_address(location.get("address")) if location.get("address") else None

        Employee = self._Employee
        try:
            existing = Employee.objects.filter(passport=passport).first()
            if existing is None:
                Employee.objects.create(
                    passport=passport,
                    fullname=display_fullname,
                    normalized_fullname=norm_fn,
                    normalized_address=norm_addr,
                    personal_data=personal,
                    location_data=location,
                    professional_data=professional,
                    bank_data=bank,
                    net_data=net,
                    unmapped_data=unmapped,
                    source_ids=_append_source_id([], source_mongo_id),
                )
                logger.info(f"SQL Storage: created employee {mask_passport(passport)}")
                return

            existing.fullname = display_fullname or existing.fullname
            existing.normalized_fullname = norm_fn or existing.normalized_fullname
            existing.normalized_address = norm_addr or existing.normalized_address
            existing.personal_data = _merge_jsonb(existing.personal_data, personal)
            existing.location_data = _merge_jsonb(existing.location_data, location)
            existing.professional_data = _merge_jsonb(existing.professional_data, professional)
            existing.bank_data = _merge_jsonb(existing.bank_data, bank)
            existing.net_data = _merge_jsonb(existing.net_data, net)
            existing.unmapped_data = _merge_jsonb(existing.unmapped_data, unmapped)
            existing.source_ids = _append_source_id(existing.source_ids, source_mongo_id)
            existing.save()
            logger.info(f"SQL Storage: updated employee {mask_passport(passport)}")
        except Exception as e:
            logger.error(f"SQL Storage error for {mask_passport(passport)}: {e}")

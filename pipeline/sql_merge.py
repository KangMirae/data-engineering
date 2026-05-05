# pipeline/sql_merge.py
"""Pure merge helpers for PostgreSQL employee rows (issue #13, testable without Django)."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from core.utils import normalize_address, normalize_fullname

BATCH_SIZE = 50
BATCH_MAX_AGE_SEC = 1.0

DOMAIN_KEYS = (
    "personal_data",
    "location_data",
    "professional_data",
    "bank_data",
    "net_data",
    "unmapped_data",
)


def parse_iso_datetime(v: Any) -> datetime | None:
    if v is None:
        return None
    if isinstance(v, datetime):
        return v if v.tzinfo else v.replace(tzinfo=timezone.utc)
    if isinstance(v, str):
        try:
            s = v.replace("Z", "+00:00")
            parsed = datetime.fromisoformat(s)
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return parsed
        except ValueError:
            return None
    return None


def iso_utc(dt: datetime) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def normalize_bank_dict(b: dict) -> dict:
    out = {k: v for k, v in b.items() if k != "IBAN"}
    if b.get("iban") is not None:
        out["iban"] = str(b["iban"]).strip().upper()
    elif b.get("IBAN") is not None:
        out["iban"] = str(b["IBAN"]).strip().upper()
    return out


def merge_non_sensitive_domain(existing: dict, incoming: dict) -> dict:
    out = dict(existing)
    for k, v in incoming.items():
        if v is None:
            continue
        cur = out.get(k)
        if cur is None:
            out[k] = v
        else:
            out[k] = v
    return out


def merge_bank_domain(
    existing: dict,
    incoming: dict,
    source_mongo_id: str,
) -> tuple[dict, list[dict]]:
    out = normalize_bank_dict(dict(existing))
    inc = normalize_bank_dict(dict(incoming))
    conflicts: list[dict] = []

    non_sensitive = {
        k: v for k, v in inc.items() if k not in ("iban", "IBAN", "salary")
    }
    out = merge_non_sensitive_domain(out, non_sensitive)

    new_iban = inc.get("iban") or inc.get("IBAN")
    if new_iban is not None:
        new_iban = str(new_iban).strip().upper()
    old_iban = out.get("iban")
    if new_iban is not None:
        if old_iban is None or str(old_iban).strip() == "":
            out["iban"] = new_iban
        else:
            old_c = str(old_iban).strip().upper()
            if old_c != new_iban:
                conflicts.append(
                    {
                        "field_name": "iban",
                        "old_value": str(old_iban),
                        "new_value": new_iban,
                        "source_mongo_id": source_mongo_id,
                        "source_domain": "bank",
                    }
                )

    new_sal = inc.get("salary")
    if new_sal is not None:
        old_sal = out.get("salary")
        if old_sal is None:
            out["salary"] = new_sal
        else:
            if str(old_sal) != str(new_sal):
                conflicts.append(
                    {
                        "field_name": "salary",
                        "old_value": str(old_sal),
                        "new_value": str(new_sal),
                        "source_mongo_id": source_mongo_id,
                        "source_domain": "bank",
                    }
                )

    return out, conflicts


def merge_one_item_into_state(
    state: dict,
    serialized: dict,
    source_ts: datetime,
    source_mongo_id: str,
) -> list[dict]:
    all_conflicts: list[dict] = []
    ts_map = state.setdefault("source_timestamps", {})
    touched = False

    for domain_key in DOMAIN_KEYS:
        incoming_domain = serialized.get(domain_key) or {}
        if not incoming_domain:
            continue

        prev_raw = ts_map.get(domain_key)
        prev_ts = parse_iso_datetime(prev_raw)
        if prev_ts and source_ts < prev_ts:
            continue

        existing_domain = dict(state.get(domain_key) or {})

        if domain_key == "bank_data":
            merged, ev = merge_bank_domain(
                existing_domain, incoming_domain, source_mongo_id
            )
            state[domain_key] = merged
            all_conflicts.extend(ev)
        else:
            state[domain_key] = merge_non_sensitive_domain(
                existing_domain, incoming_domain
            )

        ts_map[domain_key] = iso_utc(source_ts)
        touched = True

    sid = state.setdefault("source_ids", [])
    if touched and source_mongo_id and source_mongo_id not in sid:
        sid.append(source_mongo_id)

    return all_conflicts


def derive_display_fields(state: dict) -> None:
    personal = state.get("personal_data") or {}
    location = state.get("location_data") or {}
    professional = state.get("professional_data") or {}

    display = location.get("fullname") or professional.get("fullname")
    if not display and personal.get("name"):
        ln = personal.get("last_name") or ""
        display = f"{str(personal.get('name', '')).strip()} {str(ln).strip()}".strip() or None

    state["fullname"] = display or state.get("fullname")
    state["normalized_fullname"] = (
        normalize_fullname(display) if display else state.get("normalized_fullname")
    )
    addr = location.get("address")
    state["normalized_address"] = (
        normalize_address(addr) if addr else state.get("normalized_address")
    )


@dataclass
class FlushResult:
    matched_mongo_ids: list[str] = field(default_factory=list)
    conflict_mongo_ids: list[str] = field(default_factory=list)


@dataclass
class PendingUpsert:
    serialized_data: dict
    source_mongo_id: str
    source_created_at: datetime

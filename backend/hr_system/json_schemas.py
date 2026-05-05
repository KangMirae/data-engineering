"""
Dynamic JSON Schemas for django-jsonform (admin Employee domain buckets).

Schemas are built from baseline pipeline keys plus keys on the instance. Titles stay
short; optional hints use JSON Schema ``description`` (often subtler than titles).
"""
from __future__ import annotations

from collections import defaultdict
from typing import Any

from pipeline.redis_accumulator import FIELD_DOMAIN_MAP

_DOMAIN_BASELINE: dict[str, set[str]] = defaultdict(set)
for _raw_key, _domain in FIELD_DOMAIN_MAP.items():
    _DOMAIN_BASELINE[_domain].add(_raw_key)
_DOMAIN_BASELINE["bank_data"].update({"passport", "iban"})
_DOMAIN_BASELINE["net_data"].update({"ipv4"})

_JSON_BUCKET_FIELDS = frozenset(
    {"personal_data", "location_data", "professional_data", "bank_data", "net_data"}
)

# Short labels only (no type suffix in title).
_KEY_TITLE: dict[str, str] = {
    "name": "Name",
    "last_name": "Last name",
    "sex": "Sex",
    "telfnumber": "Phone",
    "passport": "Passport",
    "email": "Email",
    "e-mail": "Email",
    "fullname": "Full name",
    "city": "City",
    "address": "Address",
    "company": "Company",
    "job": "Job",
    "company_address": "Company address",
    "company_telfnumber": "Company phone",
    "company_email": "Company email",
    "company adress": "Company address",
    "company address": "Company address",
    "company telfnumber": "Company phone",
    "company e-mail": "Company email",
    "iban": "IBAN",
    "IBAN": "IBAN",
    "salary": "Salary",
    "ipv4": "IPv4",
    "IPv4": "IPv4",
}


def json_bucket_field_names() -> frozenset[str]:
    return _JSON_BUCKET_FIELDS


def _label(key: str) -> str:
    return _KEY_TITLE.get(key, key.replace("_", " ").strip().title() or key)


def _sex_schema() -> dict[str, Any]:
    """M / F / unset only (stored values); UI is typically a small select for enums."""
    return {
        "type": "string",
        "title": _label("sex"),
        "description": "M = Male, F = Female, blank = unset.",
        "enum": ["", "M", "F"],
        "default": "",
    }


def _property_schema_for_value(
    key: str,
    value: Any,
    *,
    depth: int = 0,
    domain: str | None = None,
) -> dict[str, Any]:
    if domain == "personal_data" and key == "sex":
        return _sex_schema()

    if value is None:
        return {
            "type": "string",
            "title": _label(key),
            "default": "",
        }

    if isinstance(value, bool):
        return {"type": "boolean", "title": _label(key)}

    if isinstance(value, int) and not isinstance(value, bool):
        return {"type": "integer", "title": _label(key)}

    if isinstance(value, float):
        return {"type": "number", "title": _label(key)}

    if isinstance(value, str):
        return {"type": "string", "title": _label(key), "default": ""}

    if isinstance(value, list):
        if len(value) == 0:
            return {
                "type": "array",
                "title": _label(key),
                "items": {"type": "string"},
            }
        if all(isinstance(x, str) for x in value):
            return {
                "type": "array",
                "title": _label(key),
                "items": {"type": "string"},
            }
        if all(isinstance(x, bool) for x in value):
            return {
                "type": "array",
                "title": _label(key),
                "items": {"type": "boolean"},
            }
        if all(isinstance(x, (int, float)) and not isinstance(x, bool) for x in value):
            it = "integer" if all(isinstance(x, int) and not isinstance(x, bool) for x in value) else "number"
            return {
                "type": "array",
                "title": _label(key),
                "items": {"type": it},
            }
        if depth < 2 and all(isinstance(x, dict) for x in value):
            return {
                "type": "array",
                "title": _label(key),
                "items": {
                    "type": "object",
                    "properties": _properties_from_mapping(
                        value[0] if value else {},
                        depth=depth + 1,
                        domain=domain,
                    ),
                    "additionalProperties": True,
                },
            }
        return {
            "type": "array",
            "title": _label(key),
            "items": {"type": "string"},
        }

    if isinstance(value, dict) and depth < 3:
        return {
            "type": "object",
            "title": _label(key),
            "properties": _properties_from_mapping(value, depth=depth + 1, domain=domain),
            "additionalProperties": True,
        }

    return {"type": "string", "title": _label(key), "default": ""}


def _properties_from_mapping(data: dict[str, Any], *, depth: int, domain: str | None) -> dict[str, Any]:
    props: dict[str, Any] = {}
    for k in sorted(data.keys()):
        props[k] = _property_schema_for_value(k, data[k], depth=depth, domain=domain)
    return props


def build_dynamic_domain_schema(instance: Any, field_name: str) -> dict[str, Any]:
    if field_name not in _JSON_BUCKET_FIELDS:
        field_name = "personal_data"

    data: dict[str, Any] = {}
    if instance is not None:
        raw = getattr(instance, field_name, None)
        if isinstance(raw, dict):
            data = raw

    baseline = set(_DOMAIN_BASELINE.get(field_name, ()))
    keys = sorted(baseline | set(data.keys()))
    properties: dict[str, Any] = {}
    for key in keys:
        if field_name == "personal_data" and key == "sex":
            properties[key] = _sex_schema()
            continue
        val = data.get(key)
        if key in data:
            properties[key] = _property_schema_for_value(key, val, depth=0, domain=field_name)
        else:
            properties[key] = {
                "type": "string",
                "title": _label(key),
                "default": "",
            }

    titles = {
        "personal_data": "Personal data",
        "location_data": "Location data",
        "professional_data": "Professional data",
        "bank_data": "Bank data",
        "net_data": "Net data",
    }
    return {
        "type": "object",
        "title": titles.get(field_name, field_name),
        "properties": properties,
        "additionalProperties": True,
    }


def dynamic_domain_schema_factory(field_name: str):
    def _schema(instance):
        return build_dynamic_domain_schema(instance, field_name)

    return _schema

# core/utils.py
"""
Normalization and PII masking helpers shared by the pipeline, Django, and tests.

Masking patterns are defined by project policy — do not reimplement masking in other modules.
"""
from __future__ import annotations

import re
import unicodedata
from typing import Any


def _strip_accents(value: str) -> str:
    nk = unicodedata.normalize("NFKD", value)
    return "".join(c for c in nk if not unicodedata.combining(c))


def normalize_passport(value: str | None) -> str | None:
    """Uppercase, trim, keep only [A-Z0-9] per DataProcessingPrinciples."""
    if value is None or not isinstance(value, str):
        return None
    s = value.strip().upper()
    if not s:
        return None
    return re.sub(r"[^A-Z0-9]", "", s)


def normalize_fullname(value: str | None) -> str | None:
    """Lowercase, trim, collapse spaces, strip accents, remove non-alphanumeric (keep spaces)."""
    if value is None or not isinstance(value, str):
        return None
    s = _strip_accents(value).lower().strip()
    s = re.sub(r"\s+", " ", s)
    s = re.sub(r"[^a-z0-9 ]", "", s).strip()
    return s or None


def normalize_address(value: str | None) -> str | None:
    """Same rules as fullname for address bridge keys."""
    return normalize_fullname(value)


def normalize_sex_mf(value: Any) -> str | None:
    """
    Normalize sex to 'M', 'F', or None (strict, no fuzzy matching).
    Accepts legacy strings (male/female) and single-element lists from Kafka.
    """
    if value is None:
        return None
    if isinstance(value, list):
        value = value[0] if value else None
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError("sex must be text, a one-element list, or empty")
    s = value.strip()
    if not s:
        return None
    low = s.lower()
    if low in ("f", "female"):
        return "F"
    if low in ("m", "male"):
        return "M"
    up = s.upper()
    if up == "F":
        return "F"
    if up == "M":
        return "M"
    raise ValueError("sex must be M, F, Male, Female, or empty")


def normalize_email(value: str | None) -> str | None:
    if value is None or not isinstance(value, str):
        return None
    s = value.strip().lower()
    return s or None


def mask_passport(value: str | None) -> str | None:
    if not value:
        return None
    p = str(value)
    return f"PAS****{p[-2:]}" if len(p) >= 2 else "PAS****"


def mask_fullname(value: str | None) -> str | None:
    """{first_char}*** {first_char}***** pattern when two tokens; else first token rule."""
    if not value or not isinstance(value, str):
        return None
    parts = value.strip().split()
    if len(parts) >= 2:
        a, b = parts[0], parts[1]
        return f"{a[0]}*** {b[0]}*****" if a and b else None
    if parts:
        return f"{parts[0][0]}***"
    return None


def mask_address(value: str | None) -> str | None:
    """{first_token}***"""
    if not value or not isinstance(value, str):
        return None
    tok = value.strip().split()
    if not tok:
        return None
    return f"{tok[0][:3]}***" if len(tok[0]) >= 3 else f"{tok[0]}***"


def mask_pii_data(data: dict) -> dict:
    """
    Masks sensitive HR data (PII) according to project security patterns.
    """
    masked = dict(data)

    if "passport" in masked and masked["passport"]:
        masked["passport"] = mask_passport(str(masked["passport"]))

    if "iban" in masked and masked["iban"]:
        i = str(masked["iban"])
        masked["iban"] = f"{i[:4]}****{i[-4:]}" if len(i) >= 8 else "****"

    if "IBAN" in masked and masked["IBAN"]:
        i = str(masked["IBAN"])
        masked["IBAN"] = f"{i[:4]}****{i[-4:]}" if len(i) >= 8 else "****"

    if "email" in masked and masked["email"]:
        email = str(masked["email"])
        if "@" in email:
            prefix, domain = email.split("@", 1)
            masked["email"] = f"{prefix[0]}***@{domain}" if prefix else f"***@{domain}"

    if "salary" in masked and masked["salary"] is not None:
        masked["salary"] = "[SALARY_PRESENT]"

    if "fullname" in masked and masked["fullname"]:
        masked["fullname"] = mask_fullname(str(masked["fullname"]))

    if "address" in masked and masked["address"]:
        masked["address"] = mask_address(str(masked["address"]))

    for _ip_key in ("ipv4", "IPv4"):
        if _ip_key in masked and masked[_ip_key]:
            masked[_ip_key] = "[IPv4_PRESENT]"

    return masked

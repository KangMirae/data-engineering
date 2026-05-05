# core/utils.py
"""
Normalization and PII masking helpers shared by the pipeline, Django, and tests.

Person fullnames remove leading honorific tokens (``FULLNAME_LEADING_HONORIFICS``) before
bridge-key normalization; addresses use the same character normalization **without**
honorific stripping. Masking patterns are defined by project policy — do not duplicate.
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


# Deterministic courteous / professional prefixes for person fullnames only (exact token match
# after letters-only normalization). Spanish "Dr(a)." normalizes to "dra" for comparison.
FULLNAME_LEADING_HONORIFICS: frozenset[str] = frozenset(
    {
        "mr",
        "mrs",
        "ms",
        "mx",
        "miss",
        "dr",
        "dra",
        "sir",
        "madam",
        "dame",
        "lady",
        "lord",
        "prof",
        "phd",
        "sr",
        "sra",
        "srta",
        "ing",
        "lic",
        "arq",
        "mdm",
        "mme",
        "mlle",
    }
)


def _letters_only_normalized(token: str) -> str:
    """Normalize a token to lowercase ASCII letters only (honorific list comparison key)."""
    t = _strip_accents(token).lower()
    return re.sub(r"[^a-z]", "", t)


# Short titles may appear glued to the given name without punctuation (e.g. ``MrCharles``).
# Longer tokens (``prof``, ``ing``, …) require a boundary (``.``/``-`` or uppercase start of name)
# so we do not peel ``profiling`` → ``iling``.
_HONORIFIC_GLUE_WITHOUT_BOUNDARY_OK: frozenset[str] = frozenset(
    {"mr", "mrs", "ms", "mx", "miss", "dr", "dra", "sr", "sra", "srta"}
)


def _normalize_person_name_whitespace(value: str) -> str:
    """NFKC + replace exotic spaces (NBSP, ZWSP, …) with ASCII space for deterministic parsing."""
    s = unicodedata.normalize("NFKC", value.strip())
    s = re.sub(r"[\u00a0\u1680\u2000-\u200b\u202f\u205f\u2060\u3000\ufeff]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def _letter_key_and_index_per_letter(chunk: str) -> tuple[str, list[int]]:
    """
    Build letters-only key (a-z) aligned with source character indices (one index per key letter).
    Used to map a prefix length in ``lk`` back to a split point in ``chunk``.
    """
    lk_parts: list[str] = []
    idxs: list[int] = []
    for i, ch in enumerate(chunk):
        if not unicodedata.category(ch).startswith("L"):
            continue
        slug = "".join(c for c in _strip_accents(ch).lower() if c.isalpha())
        if not slug:
            continue
        for lc in slug:
            if "a" <= lc <= "z":
                lk_parts.append(lc)
                idxs.append(i)
    return "".join(lk_parts), idxs


def _has_honorific_name_boundary(
    chunk: str, honorific_end_idx: int, rem_start_idx: int, honorific_key: str
) -> bool:
    """
    Require a clear distinction between title and given name when peeling a glued token.

    Longer titles (``prof``, ``ing``, …) never peel without punctuation or uppercase start,
    avoiding ``profiling`` -> ``iling``.
    """
    rem_ch = chunk[rem_start_idx]
    if rem_ch.isupper():
        return True
    between = chunk[honorific_end_idx + 1 : rem_start_idx]
    if re.search(r"[.\-_·\u00b7\u2010\u2013]", between):
        return True
    if honorific_key not in _HONORIFIC_GLUE_WITHOUT_BOUNDARY_OK:
        return False
    rem_tail = _letters_only_normalized(chunk[rem_start_idx:])
    if len(rem_tail) < 2:
        return False
    # Reject very short lowercase tails (e.g. ``dr`` + ``ug`` from ``drug``). Allow 4+ letters
    # so glued ``drenzo`` / ``dralma`` normalizes like spaced ``Dr Enzo`` / ``Dr Alma``.
    if rem_ch.islower() and len(rem_tail) < 4:
        return False
    return True


def _peel_glued_honorific_from_chunk(chunk: str) -> str | None:
    """If chunk is ``MrCharles`` / ``Mr.Charles`` etc., return the remainder; otherwise ``None``."""
    lk, idxs = _letter_key_and_index_per_letter(chunk)
    if len(lk) < 2:
        return None
    for h in sorted(FULLNAME_LEADING_HONORIFICS, key=len, reverse=True):
        if not lk.startswith(h):
            continue
        if len(lk) <= len(h):
            return None
        remainder = lk[len(h) :]
        if not remainder.isalpha():
            continue
        honorific_end_idx = idxs[len(h) - 1]
        rem_start_idx = idxs[len(h)]
        if not _has_honorific_name_boundary(chunk, honorific_end_idx, rem_start_idx, h):
            continue
        sliced = chunk[rem_start_idx:]
        sliced = sliced.lstrip(".-_\u00b7\u2010\u2013 \t")
        if not sliced:
            continue
        return sliced.strip()
    return None


def strip_leading_honorific_prefixes(value: str) -> str:
    """
    Strip leading courteous / administrative titles (``FULLNAME_LEADING_HONORIFICS``).

    Handles spaced tokens (``Mr. Charles``), Unicode spaces after NFKC, and glued tokens
    (``Mr.Charles``, ``MrCharles``) with deterministic boundary rules — not fuzzy matching.
    """
    s = _normalize_person_name_whitespace(value)
    if not s:
        return ""
    progressed = True
    while progressed and s:
        progressed = False
        m = re.match(r"^(\S+)(?:\s+(.*))?$", s)
        if not m:
            break
        chunk, rest = m.group(1), m.group(2) or ""

        key = _letters_only_normalized(chunk)
        if key and key in FULLNAME_LEADING_HONORIFICS:
            s = rest.strip()
            progressed = True
            continue

        peeled = _peel_glued_honorific_from_chunk(chunk)
        if peeled:
            s = f"{peeled} {rest}".strip()
            progressed = True
            continue

        break

    return s


def _normalize_bridge_string_chars(value: str) -> str | None:
    """Lowercase, collapse spaces, strip accents, alphanumeric + spaces only (shared bridge shaping)."""
    s = _strip_accents(value).lower().strip()
    s = re.sub(r"\s+", " ", s)
    s = re.sub(r"[^a-z0-9 ]", "", s).strip()
    return s or None


def normalize_fullname(value: str | None) -> str | None:
    """
    Normalize person fullnames for Redis/PostgreSQL bridge keys after honorific stripping.

    Does not infer sex from prefixes; prefixes are discarded per fixed list only.
    """
    if value is None or not isinstance(value, str):
        return None
    stripped = strip_leading_honorific_prefixes(value.strip())
    if not stripped:
        return None
    return _normalize_bridge_string_chars(stripped)


def normalize_address(value: str | None) -> str | None:
    """Bridge-key normalization for addresses (no courteous-prefix stripping — avoid eating street tokens)."""
    if value is None or not isinstance(value, str):
        return None
    return _normalize_bridge_string_chars(value.strip())


def normalize_sex_mf(value: Any) -> str | None:
    """
    Normalize sex to 'M', 'F', 'UNKNOWN', or None (strict, no fuzzy matching).
    Accepts legacy strings (male/female), unknown-code allowlist, and one-element lists from Kafka.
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
    if low in ("nd", "n/d", "na", "n/a", "x", "u", "unknown", "undef", "undefined"):
        return "UNKNOWN"
    up = s.upper()
    if up == "F":
        return "F"
    if up == "M":
        return "M"
    if up == "UNKNOWN":
        return "UNKNOWN"
    raise ValueError("sex must be M, F, UNKNOWN, Male, Female, allowed unknown-code, or empty")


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

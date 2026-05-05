"""Deterministic validation for person-name fields (no fuzzy matching)."""
from __future__ import annotations

import unicodedata


def _allowed_person_name_char(ch: str) -> bool:
    if ch in " \t":
        return True
    if ch in "-'\u2019":  # hyphen, ASCII apostrophe, right single quotation mark
        return True
    cat = unicodedata.category(ch)
    return cat.startswith("L")


def validate_person_name_fragment(value: str | None, field_label: str, *, max_len: int = 200) -> str | None:
    """
    Reject values containing any character outside Unicode letters, spaces,
    hyphen, and apostrophe (after NFC normalization). Not used for addresses or company names.
    """
    if value is None:
        return None
    if not isinstance(value, str):
        return value  # type: ignore[return-value]
    s = value.strip()
    if not s:
        return None
    s = unicodedata.normalize("NFC", s)
    for i, ch in enumerate(s):
        if not _allowed_person_name_char(ch):
            raise ValueError(
                f"{field_label}: disallowed character {ch!r} at position {i} "
                f"(only letters, spaces, hyphen, apostrophe)"
            )
    if len(s) > max_len:
        raise ValueError(f"{field_label}: exceeds maximum length ({max_len})")
    return s

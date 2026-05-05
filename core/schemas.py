# core/schemas.py
""" 
Pydantic v2 domain models for HR fragments (Kafka pipeline + Admin parity).

``model_config = ConfigDict(extra="allow")`` preserves unknown producer fields so they can
be routed to ``unmapped_data`` downstream rather than being dropped at validation time.
"""
from __future__ import annotations

import re
from typing import Any, Optional

from email_validator import EmailNotValidError, validate_email
from pydantic import BaseModel, ConfigDict, ValidationInfo, field_validator, model_validator

from core.person_validation import validate_person_name_fragment
from core.utils import normalize_passport, normalize_sex_mf, strip_leading_honorific_prefixes


def _optional_rfc_email(value: str | None, field_label: str) -> str | None:
    if value is None or (isinstance(value, str) and not value.strip()):
        return None
    if not isinstance(value, str):
        return value  # type: ignore[return-value]
    v = value.strip().lower()
    try:
        validate_email(v, check_deliverability=False)
    except EmailNotValidError as e:
        raise ValueError(f"{field_label}: {e}") from e
    return v


class PersonalData(BaseModel):
    model_config = ConfigDict(extra="allow")
    name: Optional[str] = None
    last_name: Optional[str] = None
    sex: Optional[str] = None  # cleaner: array → string
    telfnumber: Optional[str] = None
    passport: Optional[str] = None
    email: Optional[str] = None

    @field_validator("sex", mode="before")
    @classmethod
    def clean_sex(cls, v: Any) -> Any:
        """Converts ['male'] or ['female'] array to plain string."""
        if isinstance(v, list):
            return v[0] if v else None
        return v

    @field_validator("sex", mode="after")
    @classmethod
    def sex_normalize_mf(cls, v: Any) -> Any:
        """Store only M / F / UNKNOWN / unset (legacy and allowed unknown codes normalized)."""
        if v is None or (isinstance(v, str) and not v.strip()):
            return None
        return normalize_sex_mf(v)

    @field_validator("name", "last_name", mode="before")
    @classmethod
    def strip_person_name_honorifics(cls, v: Any) -> Any:
        """Same leading-title rules as ``fullname`` (e.g. producer puts ``Mr Charles`` entirely in ``name``)."""
        if isinstance(v, str):
            if not v.strip():
                return None
            stripped = strip_leading_honorific_prefixes(v)
            return stripped if stripped.strip() else None
        return v

    @field_validator("email", mode="before")
    @classmethod
    def strip_whitespace_email(cls, v: Any) -> Any:
        if isinstance(v, str):
            s = v.strip()
            return s or None
        return v

    @field_validator("passport", mode="before")
    @classmethod
    def normalize_passport_field(cls, v: Any) -> Any:
        if v is None or v == "":
            return None
        if not isinstance(v, str):
            return v
        raw = v.strip()
        n = normalize_passport(raw)
        if raw and not n:
            raise ValueError("passport: no valid characters after normalization")
        if n and len(n) > 50:
            raise ValueError("passport: exceeds maximum length (50)")
        return n

    @field_validator("name", "last_name", mode="after")
    @classmethod
    def validate_person_names(cls, v: Optional[str], info: ValidationInfo) -> Optional[str]:
        return validate_person_name_fragment(v, info.field_name)

    @field_validator("email", mode="after")
    @classmethod
    def validate_email_rfc(cls, v: Optional[str]) -> Optional[str]:
        return _optional_rfc_email(v, "email")


class LocationData(BaseModel):
    model_config = ConfigDict(extra="allow")

    fullname: Optional[str] = None
    city: Optional[str] = None
    address: Optional[str] = None

    @field_validator("fullname", mode="before")
    @classmethod
    def strip_fullname_prefixes(cls, v: Any) -> Any:
        if isinstance(v, str):
            s = v.strip()
            if not s:
                return None
            rest = strip_leading_honorific_prefixes(s)
            return rest.strip() if rest.strip() else None
        return v

    @field_validator("city", "address", mode="before")
    @classmethod
    def strip_location_strings(cls, v: Any) -> Any:
        if isinstance(v, str):
            s = v.strip()
            return s or None
        return v

    @field_validator("fullname", mode="after")
    @classmethod
    def validate_fullname_person(cls, v: Optional[str]) -> Optional[str]:
        return validate_person_name_fragment(v, "fullname")


class ProfessionalData(BaseModel):
    model_config = ConfigDict(extra="allow")

    fullname: Optional[str] = None
    company: Optional[str] = None
    job: Optional[str] = None
    company_address: Optional[str] = None  # normalized: space → underscore
    company_telfnumber: Optional[str] = None
    company_email: Optional[str] = None

    @model_validator(mode="before")
    @classmethod
    def normalize_field_names(cls, values: dict) -> dict:
        """
        Normalizes fields with spaces to underscore versions.
        e.g. 'company adress' → 'company_address'
             'company e-mail' → 'company_email'
        """
        normalized: dict = {}
        mapping = {
            "company adress": "company_address",
            "company address": "company_address",
            "company telfnumber": "company_telfnumber",
            "company e-mail": "company_email",
            "e-mail": "company_email",
        }
        for key, value in values.items():
            clean_key = mapping.get(key, key)
            normalized[clean_key] = value
        return normalized

    @field_validator("fullname", mode="before")
    @classmethod
    def strip_fullname_prefixes_prof(cls, v: Any) -> Any:
        if isinstance(v, str):
            s = v.strip()
            if not s:
                return None
            rest = strip_leading_honorific_prefixes(s)
            return rest.strip() if rest.strip() else None
        return v

    @field_validator("company", "job", "company_address", "company_telfnumber", "company_email", mode="before")
    @classmethod
    def strip_professional_strings(cls, v: Any) -> Any:
        if isinstance(v, str):
            s = v.strip()
            return s or None
        return v

    @field_validator("fullname", mode="after")
    @classmethod
    def validate_fullname_person(cls, v: Optional[str]) -> Optional[str]:
        return validate_person_name_fragment(v, "fullname")

    @field_validator("company_email", mode="after")
    @classmethod
    def validate_company_email_rfc(cls, v: Optional[str]) -> Optional[str]:
        return _optional_rfc_email(v, "company_email")


class BankData(BaseModel):
    model_config = ConfigDict(extra="allow")

    passport: Optional[str] = None
    iban: Optional[str] = None
    salary: Optional[float] = None  # cleaner: string → float

    @field_validator("passport", mode="before")
    @classmethod
    def normalize_passport_field(cls, v: Any) -> Any:
        if v is None or v == "":
            return None
        if not isinstance(v, str):
            return v
        raw = v.strip()
        n = normalize_passport(raw)
        if raw and not n:
            raise ValueError("passport: no valid characters after normalization")
        if n and len(n) > 50:
            raise ValueError("passport: exceeds maximum length (50)")
        return n

    @field_validator("salary", mode="before")
    @classmethod
    def clean_salary(cls, v: Any) -> Any:
        if v is None:
            return None
        if isinstance(v, (int, float)):
            return float(v)
        if isinstance(v, str):
            cleaned = re.sub(r"[^\d.,]", "", v)

            if "," in cleaned and "." in cleaned:
                cleaned = cleaned.replace(".", "").replace(",", ".")
            elif "," in cleaned and "." not in cleaned:
                parts = cleaned.split(",")
                if len(parts) == 2 and len(parts[1]) == 3:
                    cleaned = cleaned.replace(",", "")
                else:
                    cleaned = cleaned.replace(",", ".")

            try:
                return float(cleaned)
            except ValueError:
                return None
        return None

    @field_validator("iban", mode="before")
    @classmethod
    def normalize_iban(cls, v: Any) -> Any:
        """Accepts both 'IBAN' and 'iban' field content."""
        if isinstance(v, str):
            return v.strip().upper()
        return v

    @model_validator(mode="before")
    @classmethod
    def normalize_iban_key(cls, values: dict) -> dict:
        """Accepts uppercase 'IBAN' key from raw Kafka data."""
        if "IBAN" in values and "iban" not in values:
            values["iban"] = values.pop("IBAN")
        return values


class NetData(BaseModel):
    model_config = ConfigDict(extra="allow")

    address: Optional[str] = None
    ipv4: Optional[str] = None

    @model_validator(mode="before")
    @classmethod
    def normalize_ipv4_key(cls, values: dict) -> dict:
        """Accepts 'IPv4' key from raw Kafka data."""
        if "IPv4" in values and "ipv4" not in values:
            values["ipv4"] = values.pop("IPv4")
        return values


class EmployeeProfile(BaseModel):
    """
    Final unified profile. Used for PostgreSQL serialization.
    All domains optional — profile grows as fragments arrive.
    """

    model_config = ConfigDict(extra="allow")

    passport: str
    personal_data: Optional[PersonalData] = None
    location_data: Optional[LocationData] = None
    professional_data: Optional[ProfessionalData] = None
    bank_data: Optional[BankData] = None
    net_data: Optional[NetData] = None
    unmapped_data: Optional[dict] = None
    is_complete: bool = False

    @field_validator("passport", mode="before")
    @classmethod
    def normalize_profile_passport(cls, v: Any) -> Any:
        if not isinstance(v, str):
            return v
        raw = v.strip()
        n = normalize_passport(raw)
        if not n:
            raise ValueError("passport: required and must contain valid characters after normalization")
        if len(n) > 50:
            raise ValueError("passport: exceeds maximum length (50)")
        return n

    @property
    def completeness_score(self) -> float:
        domains = [
            self.personal_data,
            self.location_data,
            self.professional_data,
            self.bank_data,
            self.net_data,
        ]
        filled = sum(1 for d in domains if d is not None)
        return round(filled / 5, 2)

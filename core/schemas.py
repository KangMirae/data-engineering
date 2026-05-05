# core/schemas.py
import re
from typing import Optional
from pydantic import BaseModel, ConfigDict, field_validator, model_validator


class PersonalData(BaseModel):
    model_config = ConfigDict(extra="allow")
    name: Optional[str] = None
    last_name: Optional[str] = None
    sex: Optional[str] = None          # cleaner: array → string
    telfnumber: Optional[str] = None
    passport: Optional[str] = None
    email: Optional[str] = None

    @field_validator("sex", mode="before")
    @classmethod
    def clean_sex(cls, v):
        """Converts ['male'] or ['female'] array to plain string."""
        if isinstance(v, list):
            return v[0] if v else None
        return v

    @field_validator("name", "last_name", "email", mode="before")
    @classmethod
    def strip_whitespace(cls, v):
        if isinstance(v, str):
            return v.strip()
        return v


class LocationData(BaseModel):
    model_config = ConfigDict(extra="allow")

    fullname: Optional[str] = None
    city: Optional[str] = None
    address: Optional[str] = None


class ProfessionalData(BaseModel):
    model_config = ConfigDict(extra="allow")

    fullname: Optional[str] = None
    company: Optional[str] = None
    job: Optional[str] = None
    company_address: Optional[str] = None   # normalized: space → underscore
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
        normalized = {}
        mapping = {
            "company adress":     "company_address",
            "company address":    "company_address",
            "company telfnumber": "company_telfnumber",
            "company e-mail":     "company_email",
            "e-mail":             "company_email",
        }
        for key, value in values.items():
            clean_key = mapping.get(key, key)
            normalized[clean_key] = value
        return normalized


class BankData(BaseModel):
    model_config = ConfigDict(extra="allow")

    passport: Optional[str] = None
    iban: Optional[str] = None
    salary: Optional[float] = None     # cleaner: string → float

    @field_validator("salary", mode="before")
    @classmethod
    def clean_salary(cls, v):
        if v is None:
            return None
        if isinstance(v, (int, float)):
            return float(v)
        if isinstance(v, str):
            cleaned = re.sub(r"[^\d.,]", "", v)
            
            # Formato europeo: 65.000,00 (punto=miles, coma=decimal)
            if "," in cleaned and "." in cleaned:
                cleaned = cleaned.replace(".", "").replace(",", ".")
            # Formato americano: 75,000 (coma=miles, sin decimal)
            # Detectar: coma existe, no hay punto, y hay exactamente 3 dígitos tras la coma
            elif "," in cleaned and "." not in cleaned:
                parts = cleaned.split(",")
                if len(parts) == 2 and len(parts[1]) == 3:
                    cleaned = cleaned.replace(",", "")  # es separador de miles
                else:
                    cleaned = cleaned.replace(",", ".")  # es separador decimal
            
            try:
                return float(cleaned)
            except ValueError:
                return None
        return None

    @field_validator("iban", mode="before")
    @classmethod
    def normalize_iban(cls, v):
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
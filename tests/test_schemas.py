# tests/test_schemas.py
import pytest
from pydantic import ValidationError

from core.domain_buckets import validate_classified_buckets
from core.schemas import (
    BankData,
    EmployeeProfile,
    LocationData,
    NetData,
    PersonalData,
    ProfessionalData,
)


class TestPersonalDataCleaner:

    def test_extra_fields_allowed(self):
        p = PersonalData.model_validate({"name": "Ana", "unexpected_meta": "x"})
        dumped = p.model_dump()
        assert dumped["name"] == "Ana"
        assert dumped["unexpected_meta"] == "x"

    def test_sex_array_to_string(self):
        p = PersonalData(sex=["female"])
        assert p.sex == "F"

    def test_sex_already_string(self):
        p = PersonalData(sex="male")
        assert p.sex == "M"

    def test_sex_nd_maps_to_unknown(self):
        p = PersonalData(sex=["ND"])
        assert p.sex == "UNKNOWN"

    def test_sex_na_maps_to_unknown(self):
        p = PersonalData(sex="N/A")
        assert p.sex == "UNKNOWN"

    def test_sex_empty_array_returns_none(self):
        p = PersonalData(sex=[])
        assert p.sex is None

    def test_sex_none_stays_none(self):
        p = PersonalData(sex=None)
        assert p.sex is None

    def test_strips_whitespace_from_name(self):
        p = PersonalData(name="  Ana  ", last_name="  García  ")
        assert p.name == "Ana"
        assert p.last_name == "García"

    def test_valid_full_personal_fragment(self):
        p = PersonalData(
            name="Ana", last_name="García",
            sex=["female"], passport="AB123456",
            telfnumber="600123456", email="ana@test.com"
        )
        assert p.passport == "AB123456"
        assert p.sex == "F"

    def test_sex_invalid_rejected(self):
        with pytest.raises(ValidationError):
            PersonalData(sex="maybe")

    def test_invalid_email_rejected(self):
        with pytest.raises(ValidationError):
            PersonalData(email="not-an-email")

    def test_name_disallowed_symbols_still_rejected(self):
        """Honorific stripping does not allow arbitrary punctuation in person name fields."""
        with pytest.raises(ValidationError):
            PersonalData(name="No@Name", last_name="Smith")

    def test_name_honorific_only_strips_to_none(self):
        """``Dr(a).`` alone was invalid before; leading titles are removed and name may be empty."""
        p = PersonalData(name="Sr. Dr.", last_name="Smith", passport="AB123456")
        assert p.name is None
        assert p.last_name == "Smith"

    def test_location_fullname_invalid_rejected(self):
        with pytest.raises(ValidationError):
            LocationData(fullname="X@#$")


class TestDomainBucketValidation:

    def test_validate_classified_buckets_rejects_bad_personal(self):
        ok, err = validate_classified_buckets(
            {"personal_data": {"email": "bad", "name": "Ana"}}
        )
        assert ok is False
        assert err is not None
        assert "personal_data" in err


class TestBankDataCleaner:

    def test_salary_euro_string_to_float(self):
        b = BankData(salary="50000€")
        assert b.salary == 50000.0

    def test_salary_rial_symbol(self):
        b = BankData(salary="148907﷼")
        assert b.salary == 148907.0

    def test_salary_with_dollar_and_spaces(self):
        b = BankData(salary="$ 75,000")
        assert b.salary == 75000.0

    def test_salary_european_format(self):
        """65.000,00 (European) should parse to 65000.0"""
        b = BankData(salary="65.000,00")
        assert b.salary == 65000.0

    def test_salary_already_float(self):
        b = BankData(salary=50000.0)
        assert b.salary == 50000.0

    def test_salary_none_stays_none(self):
        b = BankData(salary=None)
        assert b.salary is None

    def test_salary_unparseable_returns_none(self):
        b = BankData(salary="not-a-number")
        assert b.salary is None

    def test_iban_uppercase_key_normalized(self):
        """Raw Kafka sends 'IBAN' in uppercase — must be accepted."""
        b = BankData(**{"IBAN": "ES1234567890", "passport": "AB123"})
        assert b.iban == "ES1234567890"

    def test_iban_normalized_to_uppercase(self):
        b = BankData(iban="es1234567890")
        assert b.iban == "ES1234567890"


class TestProfessionalDataCleaner:

    def test_company_adress_key_normalized(self):
        """'company adress' (with space, typo) → 'company_address'"""
        p = ProfessionalData(**{"company adress": "Gran Via 10", "company": "TechCorp"})
        assert p.company_address == "Gran Via 10"

    def test_company_email_key_normalized(self):
        p = ProfessionalData(**{"company e-mail": "hr@tech.com"})
        assert p.company_email == "hr@tech.com"

    def test_company_telfnumber_normalized(self):
        p = ProfessionalData(**{"company telfnumber": "+34 91 000 0000"})
        assert p.company_telfnumber == "+34 91 000 0000"


class TestNetData:

    def test_ipv4_uppercase_key_normalized(self):
        """Raw Kafka sends 'IPv4' — must be accepted."""
        n = NetData(**{"IPv4": "192.168.1.1", "address": "Calle Mayor 1"})
        assert n.ipv4 == "192.168.1.1"


class TestEmployeeProfile:

    def test_completeness_score_zero(self):
        profile = EmployeeProfile(passport="AB123")
        assert profile.completeness_score == 0.0

    def test_completeness_score_partial(self):
        profile = EmployeeProfile(
            passport="AB123",
            personal_data=PersonalData(name="Ana"),
            bank_data=BankData(salary=50000.0)
        )
        assert profile.completeness_score == 0.4

    def test_completeness_score_full(self):
        profile = EmployeeProfile(
            passport="AB123",
            personal_data=PersonalData(),
            location_data=None,
            professional_data=ProfessionalData(),
            bank_data=BankData(),
            net_data=NetData()
        )
        # 4 of 5 present
        assert profile.completeness_score == 0.8
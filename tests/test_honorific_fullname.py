"""Honorific stripping for fullname bridge keys (DataProcessingPrinciples §3.6.0)."""

import pytest

from core.schemas import LocationData, PersonalData, ProfessionalData
from core.utils import normalize_address, normalize_fullname, strip_leading_honorific_prefixes


@pytest.mark.parametrize(
    "raw,expected_after_strip",
    [
        ("Dr. Ana García", "Ana García"),
        ("Mr. John Smith", "John Smith"),
        ("Mr Charles", "Charles"),
        ("Mr.Charles", "Charles"),
        ("MrCharles", "Charles"),
        ("Mrs. Jane Doe", "Jane Doe"),
        ("Dr(a). María López", "María López"),
        ("Sra.  Carmen Ruiz", "Carmen Ruiz"),
        ("Prof. Luis Gómez", "Luis Gómez"),
        ("Ana García", "Ana García"),
        ("dr   Ana", "Ana"),
        ("Sr. Dr. Juan Pico", "Juan Pico"),
        ("Mr\u00a0Charles", "Charles"),
        # User-reported Spanish / English producer shapes
        ("Sr(a). Octavio", "Octavio"),
        ("Mr Mohammed", "Mohammed"),
        ("Dr(a). Enzo", "Enzo"),
        ("Dr(a). Alma", "Alma"),
        ("Dr Graham", "Graham"),
        ("Dr. Diana", "Diana"),
        ("Sr(a). Constanza", "Constanza"),
        # Glued / all-lowercase (no space after title)
        ("drenzo", "enzo"),
        ("dralma", "alma"),
        ("Dr(a).Enzo", "Enzo"),
        ("Sr(a).Octavio", "Octavio"),
    ],
)
def test_strip_leading_honorific_prefixes(raw: str, expected_after_strip: str) -> None:
    assert strip_leading_honorific_prefixes(raw.strip()) == expected_after_strip


def test_normalize_fullname_matches_with_or_without_honorific() -> None:
    assert normalize_fullname("Dr. Ana García") == normalize_fullname("Ana García")
    assert normalize_fullname("Mr. Juan Pérez") == "juan perez"


def test_normalize_address_does_not_strip_doctor_token() -> None:
    """Street names must not use person honorific stripping."""
    n = normalize_address("Calle Doctor Fleming 5")
    assert n is not None
    assert "doctor" in n


def test_location_data_stores_stripped_fullname() -> None:
    loc = LocationData(fullname="Dr. Ana García", city="Madrid", address="Calle 1")
    assert loc.fullname == "Ana García"


def test_professional_data_strips_spanish_dr_a() -> None:
    prof = ProfessionalData(fullname="Dr(a). Carmen Díaz", company="ACME", job="Dev")
    assert prof.fullname == "Carmen Díaz"


def test_fullname_only_honorifics_becomes_none() -> None:
    loc = LocationData(fullname="Sr. Dr.", city="X", address="Y")
    assert loc.fullname is None


def test_profiling_word_not_stripped_like_honorific() -> None:
    """Long titles need a boundary — avoid peeling ``prof`` from unrelated words."""
    assert strip_leading_honorific_prefixes("Profiling team") == "Profiling team"


def test_personal_data_name_strips_mr() -> None:
    p = PersonalData(passport="AB123456", name="Mr Charles")
    assert p.name == "Charles"


def test_normalize_fullname_equivalent_mr_variants() -> None:
    assert normalize_fullname("Mr Charles") == normalize_fullname("Charles")
    assert normalize_fullname("Mr.Charles") == normalize_fullname("Charles")


def test_glued_lowercase_four_letter_name_normalizes() -> None:
    assert normalize_fullname("drenzo") == normalize_fullname("Enzo")
    assert normalize_fullname("dralma") == normalize_fullname("Alma")


def test_drug_not_peeled_to_ug() -> None:
    assert strip_leading_honorific_prefixes("drug") == "drug"

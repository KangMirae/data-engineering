# tests/conftest.py
import pytest
import fakeredis
from unittest.mock import patch


@pytest.fixture
def fake_redis():
    """
    Provides a fake Redis instance (no real Redis needed).
    Auto-patched into get_redis_client for all tests.
    """
    server = fakeredis.FakeServer()
    client = fakeredis.FakeRedis(server=server, decode_responses=True)
    return client


@pytest.fixture(autouse=False)
def patch_redis(fake_redis):
    """
    Patches get_redis_client globally so no real Redis is needed.
    Use this fixture in any test class or function.
    """
    with patch("core.database.get_redis_client", return_value=fake_redis):
        with patch("pipeline.redis_identity.get_redis_client", return_value=fake_redis):
            with patch("pipeline.redis_accumulator.get_redis_client", return_value=fake_redis):
                yield fake_redis


# ── Reusable fragment fixtures ──────────────────────────────────────────────

@pytest.fixture
def personal_fragment():
    return {
        "name": "Ana",
        "last_name": "García",
        "sex": ["female"],
        "passport": "AB123456",
        "telfnumber": "600123456",
        "email": "ana@example.com"
    }

@pytest.fixture
def location_fragment():
    return {
        "fullname": "Ana García",
        "city": "Madrid",
        "address": "Calle Mayor 1"
    }

@pytest.fixture
def professional_fragment():
    return {
        "fullname": "Ana García",
        "company": "TechCorp",
        "job": "Data Engineer",
        "company adress": "Gran Via 10",
        "company e-mail": "hr@techcorp.com"
    }

@pytest.fixture
def bank_fragment():
    return {
        "passport": "AB123456",
        "IBAN": "ES1234567890",
        "salary": "50000€"
    }

@pytest.fixture
def net_fragment():
    return {
        "address": "Calle Mayor 1",
        "IPv4": "192.168.1.1"
    }
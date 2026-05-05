# tests/test_identity.py
import pytest

from core.utils import normalize_address, normalize_fullname, normalize_passport
from pipeline.redis_identity import IdentityResolver


class TestBridgeCreation:

    def test_name_to_pass_bridge_created(self, patch_redis):
        resolver = IdentityResolver()
        resolver.register_identity_bridges(
            {"name": "Ana", "last_name": "García", "passport": "AB123456"}
        )
        nf = normalize_fullname("Ana García")
        assert patch_redis.get(f"fullname:{nf}") == normalize_passport("AB123456")

    def test_addr_to_name_bridge_created(self, patch_redis):
        resolver = IdentityResolver()
        resolver.register_identity_bridges(
            {"fullname": "Ana García", "address": "Calle Mayor 1"}
        )
        na = normalize_address("Calle Mayor 1")
        nf = normalize_fullname("Ana García")
        assert patch_redis.get(f"address:{na}") == nf

    def test_no_bridge_when_last_name_too_short(self, patch_redis):
        resolver = IdentityResolver()
        resolver.register_identity_bridges(
            {"name": "Diogo", "last_name": "do", "passport": "XY999"}
        )
        keys = patch_redis.keys("fullname:*")
        assert len(keys) == 0

    def test_no_bridge_without_passport(self, patch_redis):
        resolver = IdentityResolver()
        resolver.register_identity_bridges({"name": "Ana", "last_name": "García"})
        keys = patch_redis.keys("fullname:*")
        assert len(keys) == 0


class TestPassportResolution:

    def test_resolve_direct_passport(self, patch_redis):
        resolver = IdentityResolver()
        result = resolver.resolve_passport({"passport": "AB123456", "IBAN": "ES123"})
        assert result == normalize_passport("AB123456")

    def test_resolve_via_fullname_bridge(self, patch_redis):
        resolver = IdentityResolver()
        nf = normalize_fullname("Ana García")
        patch_redis.set(f"fullname:{nf}", "AB123456")
        result = resolver.resolve_passport({"fullname": "Ana García", "city": "Madrid"})
        assert result == "AB123456"

    def test_resolve_via_double_chain(self, patch_redis):
        resolver = IdentityResolver()
        na = normalize_address("Calle Mayor 1")
        nf = normalize_fullname("Ana García")
        patch_redis.set(f"address:{na}", nf)
        patch_redis.set(f"fullname:{nf}", "AB123456")
        result = resolver.resolve_passport(
            {"address": "Calle Mayor 1", "IPv4": "1.2.3.4"}
        )
        assert result == "AB123456"

    def test_resolve_returns_none_when_no_anchor(self, patch_redis):
        resolver = IdentityResolver()
        result = resolver.resolve_passport({"company": "TechCorp"})
        assert result is None

    def test_resolve_returns_none_when_bridge_missing(self, patch_redis):
        resolver = IdentityResolver()
        result = resolver.resolve_passport({"fullname": "Unknown Person", "city": "X"})
        assert result is None


class TestDeepMerge:

    def test_merge_fills_empty_fields(self, patch_redis):
        resolver = IdentityResolver()
        resolver.deep_merge("AB123", {"name": "Ana", "city": "Madrid"})
        state = resolver.get_state("AB123")
        assert state["name"] == "Ana"
        assert state["city"] == "Madrid"

    def test_merge_does_not_overwrite_existing(self, patch_redis):
        resolver = IdentityResolver()
        resolver.deep_merge("AB123", {"salary": 50000})
        resolver.deep_merge("AB123", {"salary": 99999})
        state = resolver.get_state("AB123")
        assert state["salary"] == 50000

    def test_merge_fills_null_with_new_value(self, patch_redis):
        resolver = IdentityResolver()
        resolver.deep_merge("AB123", {"name": "Ana", "city": None})
        resolver.deep_merge("AB123", {"city": "Madrid"})
        state = resolver.get_state("AB123")
        assert state["city"] == "Madrid"


class TestDomainStatus:

    def test_domain_status_updated(self, patch_redis):
        resolver = IdentityResolver()
        resolver.update_domain_status("AB123", "personal_data")
        resolver.update_domain_status("AB123", "bank_data")
        status = resolver.get_domain_status("AB123")
        assert "personal_data" in status
        assert "bank_data" in status

    def test_is_complete_false_with_partial_domains(self, patch_redis):
        resolver = IdentityResolver()
        for domain in ["personal_data", "bank_data", "location_data"]:
            resolver.update_domain_status("AB123", domain)
        assert resolver.is_complete("AB123") is False

    def test_is_complete_true_with_all_domains(self, patch_redis):
        resolver = IdentityResolver()
        for domain in [
            "personal_data",
            "bank_data",
            "location_data",
            "professional_data",
            "net_data",
        ]:
            resolver.update_domain_status("AB123", domain)
        assert resolver.is_complete("AB123") is True

# tests/test_accumulator.py
import pytest

from core.utils import normalize_address
from pipeline.redis_accumulator import FIELD_DOMAIN_MAP, RedisAccumulator


class TestFieldClassification:

    def test_passport_goes_to_personal(self, patch_redis):
        acc = RedisAccumulator()
        result = acc.classify_fragment({"passport": "AB123", "name": "Ana"})
        assert "personal_data" in result
        assert result["personal_data"]["passport"] == "AB123"

    def test_salary_goes_to_bank(self, patch_redis):
        acc = RedisAccumulator()
        result = acc.classify_fragment({"salary": "50000€", "IBAN": "ES123"})
        assert "bank_data" in result

    def test_ipv4_goes_to_net(self, patch_redis):
        acc = RedisAccumulator()
        result = acc.classify_fragment({"IPv4": "1.2.3.4", "address": "Calle 1"})
        assert "net_data" in result

    def test_unknown_field_goes_to_unmapped(self, patch_redis):
        acc = RedisAccumulator()
        result = acc.classify_fragment({"weird_field": "whatever", "another_unknown": 42})
        assert "unmapped_data" in result
        assert result["unmapped_data"]["weird_field"] == "whatever"

    def test_all_five_domains_classifiable(self, patch_redis):
        """Every field in FIELD_DOMAIN_MAP should classify correctly."""
        acc = RedisAccumulator()
        fragment = {field: "test_value" for field in FIELD_DOMAIN_MAP.keys()}
        result = acc.classify_fragment(fragment)
        classified_domains = set(result.keys()) - {"unmapped_data"}
        assert classified_domains == {
            "personal_data", "location_data", "professional_data",
            "bank_data", "net_data"
        }


class TestOutOfOrderResolution:

    def test_location_before_personal(self, patch_redis):
        """
        Location arrives first (no bridge yet) → saved as pending.
        Personal arrives second → bridge created → pending resolved.
        Final state must have both domains.
        """
        acc = RedisAccumulator()

        # Location arrives first — no bridge → pending
        result1 = acc.process_fragment({
            "fullname": "Ana García", "city": "Madrid", "address": "Calle Mayor 1"
        })
        assert result1 is None  # not yet resolvable

        # Personal arrives — creates bridge → triggers retry
        result2 = acc.process_fragment({
            "name": "Ana", "last_name": "García",
            "passport": "AB123456", "sex": ["female"]
        })
        assert result2 == "AB123456"

        # Both domains should now be present
        domains = acc.resolver.get_domain_status("AB123456")
        assert "personal_data" in domains
        assert "location_data" in domains

    def test_net_data_before_location_and_personal(self, patch_redis):
        """
        Net Data arrives first → pending by address.
        Location arrives → addr→name bridge, but no name→pass yet → pending by name.
        Personal arrives → all chains resolved.
        """
        acc = RedisAccumulator()

        # Net Data first — no bridge
        acc.process_fragment({"address": "Calle Mayor 1", "IPv4": "1.2.3.4"})

        # Location second — creates addr→name bridge, but name→pass still missing
        acc.process_fragment({
            "fullname": "Ana García", "city": "Madrid", "address": "Calle Mayor 1"
        })

        # Personal last — creates name→pass bridge, resolves everything
        result = acc.process_fragment({
            "name": "Ana", "last_name": "García",
            "passport": "AB123456", "sex": ["female"]
        })
        assert result == "AB123456"

        domains = acc.resolver.get_domain_status("AB123456")
        assert "net_data" in domains
        assert "location_data" in domains
        assert "personal_data" in domains

    def test_honorific_fullname_is_stripped_before_state_store(self, patch_redis):
        acc = RedisAccumulator()
        result = acc.process_fragment(
            {"passport": "AB123456", "fullname": "Dr(a). Francisco", "city": "Madrid"}
        )
        assert result == "AB123456"
        state = acc.get_serialized_state("AB123456")
        assert state["location_data"]["fullname"] == "Francisco"

    def test_personal_name_honorific_stripped_before_state_store(self, patch_redis):
        acc = RedisAccumulator()
        result = acc.process_fragment(
            {"passport": "AB123456", "name": "Mr Mohammed", "last_name": "Ali"}
        )
        assert result == "AB123456"
        state = acc.get_serialized_state("AB123456")
        assert state["personal_data"]["name"] == "Mohammed"

    def test_sex_unknown_code_canonicalized_before_state_store(self, patch_redis):
        acc = RedisAccumulator()
        result = acc.process_fragment(
            {"passport": "AB123456", "name": "Ana", "last_name": "Garcia", "sex": "ND"}
        )
        assert result == "AB123456"
        state = acc.get_serialized_state("AB123456")
        assert state["personal_data"]["sex"] == "UNKNOWN"

    def test_all_fragments_out_of_order(
        self, patch_redis,
        personal_fragment, location_fragment,
        professional_fragment, bank_fragment, net_fragment
    ):
        """
        All 5 fragments in worst-case order: Net → Professional → Location → Bank → Personal.
        Final result must be complete=True regardless of order.
        """
        acc = RedisAccumulator()

        for fragment in [net_fragment, professional_fragment,
                         location_fragment, bank_fragment, personal_fragment]:
            acc.process_fragment(fragment)

        assert acc.resolver.is_complete("AB123456") is True


class TestOrphanDetection:

    def test_fragment_with_no_anchor_is_orphan(self, patch_redis):
        """Fragment with no passport, name, or address cannot be resolved."""
        acc = RedisAccumulator()
        result = acc.process_fragment({"company": "TechCorp", "job": "Engineer"})
        assert result is None

    def test_orphan_does_not_create_redis_state(self, patch_redis):
        acc = RedisAccumulator()
        acc.process_fragment({"company": "TechCorp"})
        keys = patch_redis.keys("state:*")
        assert len(keys) == 0

    def test_fragment_with_only_address_saved_as_pending(self, patch_redis):
        acc = RedisAccumulator()
        acc.process_fragment({"address": "Calle Mayor 1", "IPv4": "1.2.3.4"})
        na = normalize_address("Calle Mayor 1")
        pending = patch_redis.lrange(f"pending:addr:{na}", 0, -1)
        assert len(pending) == 1


class TestUnmappedData:

    def test_unmapped_fields_captured(self, patch_redis):
        acc = RedisAccumulator()
        acc.process_fragment({
            "passport": "AB123456",
            "name": "Ana", "last_name": "García",
            "mystery_field": "strange_value",
            "another_unknown": 42
        })
        state = acc.get_serialized_state("AB123456")
        assert "mystery_field" in state["unmapped_data"]
        assert "another_unknown" in state["unmapped_data"]

    def test_known_fields_not_in_unmapped(self, patch_redis):
        acc = RedisAccumulator()
        acc.process_fragment({"passport": "AB123456", "name": "Ana", "last_name": "García"})
        state = acc.get_serialized_state("AB123456")
        assert "name" not in state.get("unmapped_data", {})
        assert "passport" not in state.get("unmapped_data", {})
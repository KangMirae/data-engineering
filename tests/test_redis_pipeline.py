# tests/test_redis_pipeline.py
import pytest

from core.utils import normalize_address
from pipeline.redis_accumulator import RedisAccumulator


def test_full_pipeline_flow(patch_redis):
    accumulator = RedisAccumulator()

    net_fragment = {"address": "Calle Falsa 123", "IPv4": "192.168.1.45"}
    res_net = accumulator.process_fragment(net_fragment)
    assert res_net is None
    na = normalize_address("Calle Falsa 123")
    assert patch_redis.exists(f"pending:addr:{na}")

    personal_fragment = {
        "passport": "XYZ789",
        "name": "Bruno",
        "last_name": "Diaz",
        "sex": "M",
    }
    res_pers = accumulator.process_fragment(personal_fragment)
    assert res_pers == "XYZ789"

    location_fragment = {
        "fullname": "Bruno Diaz",
        "address": "Calle Falsa 123",
        "city": "Gotham",
    }
    res_loc = accumulator.process_fragment(location_fragment)
    assert res_loc == "XYZ789"
    assert not patch_redis.exists(f"pending:addr:{na}")

    final_state = accumulator.get_serialized_state("XYZ789")
    assert final_state["is_complete"] is False
    assert final_state["net_data"]["IPv4"] == "192.168.1.45"
    assert final_state["location_data"]["city"] == "Gotham"

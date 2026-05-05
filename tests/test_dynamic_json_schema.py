from types import SimpleNamespace

from hr_system.json_schemas import build_dynamic_domain_schema


def test_dynamic_schema_includes_data_keys_and_baseline():
    inst = SimpleNamespace(
        personal_data={"email": "a@b.co", "sex": ["female"], "custom_meta": {"x": 1}},
        location_data={},
        professional_data={},
        bank_data={"salary": 50000.5},
        net_data={"IPv4": "10.0.0.1"},
    )
    s = build_dynamic_domain_schema(inst, "personal_data")
    assert s["type"] == "object"
    assert "email" in s["properties"]
    assert s["properties"]["email"]["type"] == "string"
    assert s["properties"]["sex"]["enum"] == ["", "M", "F"]
    assert s["properties"]["custom_meta"]["type"] == "object"

    b = build_dynamic_domain_schema(inst, "bank_data")
    assert "iban" in b["properties"]  # baseline
    assert b["properties"]["salary"]["type"] == "number"

    n = build_dynamic_domain_schema(inst, "net_data")
    assert "IPv4" in n["properties"]
    assert "ipv4" in n["properties"]  # baseline lowercase


def test_dynamic_schema_add_form_none_instance():
    s = build_dynamic_domain_schema(None, "personal_data")
    assert "passport" in s["properties"]
    assert s["properties"]["name"]["type"] == "string"

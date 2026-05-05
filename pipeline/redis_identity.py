# pipeline/redis_identity.py
"""
Redis identity bridges and per-passport JSON state (not a source of truth — Postgres is).

Implements exact-match bridge keys only (no fuzzy matching), supporting the chain:
passport ↔ fullname ↔ address as required by project principles.
"""
from __future__ import annotations

import json
from loguru import logger

from core.database import get_redis_client
from core.utils import normalize_address, normalize_fullname, normalize_passport

# Keep aligned with redis_accumulator.py (temporary 1-minute TTL for test validation).
TTL_SECONDS = 60


class IdentityResolver:
    """
    Maintains Redis keys:

    - ``fullname:{normalized}`` → normalized passport string
    - ``address:{normalized_address}`` → normalized fullname string (bridge step before passport)
    - ``passport:{np}:state`` → merged scalar fields for hot assembly

    Values are plain strings or JSON; callers must normalize via ``core.utils`` helpers.
    """

    def __init__(self):
        self.redis = get_redis_client()

    def register_identity_bridges(self, fragment: dict):
        passport = fragment.get("passport")
        name = fragment.get("name")
        last_name = fragment.get("last_name")
        fullname = fragment.get("fullname")
        address = fragment.get("address")

        if name and last_name and not fullname:
            if len(str(last_name).strip()) > 3:
                fullname = f"{name} {last_name}"

        np = normalize_passport(passport) if passport else None
        nf = normalize_fullname(fullname) if fullname else None
        na = normalize_address(address) if address else None

        if np and nf:
            self.redis.set(f"fullname:{nf}", np, ex=TTL_SECONDS)
            logger.debug("Registered Redis bridge fullname→passport")

        if na and nf:
            self.redis.set(f"address:{na}", nf, ex=TTL_SECONDS)
            logger.debug("Registered Redis bridge address→fullname")

    def resolve_passport(self, fragment: dict) -> str | None:
        if raw_p := fragment.get("passport"):
            np = normalize_passport(str(raw_p))
            if np:
                return np

        fullname = fragment.get("fullname")
        name = fragment.get("name")
        last_name = fragment.get("last_name")

        if not fullname and name and last_name:
            if len(str(last_name).strip()) > 3:
                fullname = f"{name} {last_name}"

        if fullname:
            nf = normalize_fullname(fullname)
            if nf and (p := self.redis.get(f"fullname:{nf}")):
                return p

        if addr := fragment.get("address"):
            na = normalize_address(str(addr))
            if na and (fn := self.redis.get(f"address:{na}")):
                if p := self.redis.get(f"fullname:{fn}"):
                    return p

        return None

    def deep_merge(self, passport: str, new_fields: dict):
        np = normalize_passport(passport) or passport
        key = f"passport:{np}:state"
        raw = self.redis.get(key)
        current = json.loads(raw) if raw else {}
        for k, v in new_fields.items():
            if v is not None and (k not in current or current[k] is None):
                current[k] = v
        self.redis.set(key, json.dumps(current), ex=TTL_SECONDS)
        return current

    def get_state(self, passport: str) -> dict:
        np = normalize_passport(passport) or passport
        raw = self.redis.get(f"passport:{np}:state")
        return json.loads(raw) if raw else {}

    def update_domain_status(self, passport: str, domain: str):
        np = normalize_passport(passport) or passport
        key = f"passport:{np}:status"
        self.redis.sadd(key, domain)
        self.redis.expire(key, TTL_SECONDS)

    def get_domain_status(self, passport: str) -> set:
        np = normalize_passport(passport) or passport
        return self.redis.smembers(f"passport:{np}:status")

    def is_complete(self, passport: str) -> bool:
        required = {
            "personal_data",
            "location_data",
            "professional_data",
            "bank_data",
            "net_data",
        }
        return required.issubset(self.get_domain_status(passport))

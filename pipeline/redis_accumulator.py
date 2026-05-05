# pipeline/redis_accumulator.py
"""
Redis-backed fragment assembly: map incoming Kafka fields to domain buckets per passport.

Uses ``IdentityResolver`` for bridge keys (fullname / address). Pending lists defer fragments
until a passport-backed bridge exists. TTL must stay aligned with DataProcessingPrinciples (30 minutes).
"""
from __future__ import annotations

import json
from loguru import logger

from core.database import get_redis_client
from core.domain_buckets import validate_classified_buckets
from core.utils import (
    normalize_address,
    normalize_fullname,
    normalize_passport,
    normalize_sex_mf,
    strip_leading_honorific_prefixes,
)
from pipeline.redis_identity import IdentityResolver

# Temporary testing override: 1 minute TTL for pending/bridge behavior validation.
TTL_SECONDS = 60

FIELD_DOMAIN_MAP = {
    "name": "personal_data",
    "last_name": "personal_data",
    "sex": "personal_data",
    "telfnumber": "personal_data",
    "passport": "personal_data",
    "email": "personal_data",
    "e-mail": "personal_data",
    "fullname": "location_data",
    "city": "location_data",
    "address": "location_data",
    "company": "professional_data",
    "company adress": "professional_data",
    "company address": "professional_data",
    "company telfnumber": "professional_data",
    "company e-mail": "professional_data",
    "job": "professional_data",
    "IBAN": "bank_data",
    "salary": "bank_data",
    "IPv4": "net_data",
}


class RedisAccumulator:
    """
    Classifies payloads into Pydantic domain dicts, merges into Redis per normalized passport,
    and coordinates retries of fragments that arrived before identity bridges existed.
    """

    def __init__(self):
        self.resolver = IdentityResolver()
        self.redis = get_redis_client()

    def classify_fragment(self, fragment: dict) -> dict:
        buckets: dict = {}
        for field, value in fragment.items():
            domain = FIELD_DOMAIN_MAP.get(field, "unmapped_data")
            buckets.setdefault(domain, {})[field] = value
        return buckets

    def _canonicalize_fragment(self, fragment: dict) -> dict:
        """
        Normalize person-name fields before Redis/domain accumulation.

        Raw Mongo payload remains untouched; this affects only staged/processed state that
        will eventually flow into PostgreSQL.
        """
        out = dict(fragment)
        for key in ("fullname", "name", "last_name"):
            val = out.get(key)
            if not isinstance(val, str):
                continue
            s = val.strip()
            if not s:
                out[key] = None
                continue
            stripped = strip_leading_honorific_prefixes(s)
            out[key] = stripped.strip() if stripped.strip() else None
        raw_sex = out.get("sex")
        if raw_sex is not None:
            try:
                out["sex"] = normalize_sex_mf(raw_sex)
            except ValueError:
                # Validation gate should reject unsupported sex values before accumulation.
                # Keep original value here so behavior remains explicit in any direct-call paths.
                out["sex"] = raw_sex
        return out

    def _domains_key(self, passport: str) -> str:
        np = normalize_passport(passport) or passport
        return f"passport:{np}:domains"

    def _save_pending_fragment(self, fragment: dict):
        address = fragment.get("address")
        if address:
            na = normalize_address(str(address))
            if na:
                key = f"pending:addr:{na}"
                self.redis.rpush(key, json.dumps(fragment))
                self.redis.expire(key, TTL_SECONDS)
                logger.debug("Pending net-style fragment stored by normalized address")

    def _retry_pending_fragments(self, address: str):
        na = normalize_address(address)
        if not na:
            return
        key = f"pending:addr:{na}"
        pending = self.redis.lrange(key, 0, -1)
        if not pending:
            return
        logger.info("Retrying address-pending fragments")
        self.redis.delete(key)
        for raw in pending:
            fragment = json.loads(raw)
            passport = self.resolver.resolve_passport(fragment)
            if passport:
                self._accumulate(passport, fragment)
                logger.info("Address-pending fragment resolved")
            else:
                fullname_norm = self.redis.get(f"address:{na}")
                if fullname_norm:
                    key_name = f"pending:name:{fullname_norm}"
                    self.redis.rpush(key_name, raw)
                    self.redis.expire(key_name, TTL_SECONDS)
                    logger.debug("Re-queued as name-pending")

    def _save_pending_by_name(self, fragment: dict):
        fullname = fragment.get("fullname")
        if fullname:
            nf = normalize_fullname(str(fullname))
            if nf:
                key = f"pending:name:{nf}"
                self.redis.rpush(key, json.dumps(fragment))
                self.redis.expire(key, TTL_SECONDS)
                logger.debug("Pending by normalized fullname")

    def _retry_pending_by_name(self, fullname: str):
        nf = normalize_fullname(fullname)
        if not nf:
            return
        key = f"pending:name:{nf}"
        pending = self.redis.lrange(key, 0, -1)
        if not pending:
            return
        logger.info("Retrying name-pending fragments")
        for raw in pending:
            fragment = json.loads(raw)
            passport = self.resolver.resolve_passport(fragment)
            if passport:
                self._accumulate(passport, fragment)
                logger.info("Name-pending fragment resolved")
        self.redis.delete(key)

    def _accumulate(self, passport: str, fragment: dict):
        self.resolver.deep_merge(passport, fragment)

        classified = self.classify_fragment(fragment)
        domain_key = self._domains_key(passport)
        raw = self.redis.get(domain_key)
        existing = json.loads(raw) if raw else {}

        for domain, fields in classified.items():
            existing.setdefault(domain, {})
            existing[domain].update(fields)

        self.redis.set(domain_key, json.dumps(existing), ex=TTL_SECONDS)

        for field in fragment.keys():
            if domain := FIELD_DOMAIN_MAP.get(field):
                self.resolver.update_domain_status(passport, domain)

        logger.debug(
            "Fragment accumulated into Redis domain buckets",
            extra={"domains_known": list(self.resolver.get_domain_status(passport))},
        )

    def process_fragment(self, fragment: dict) -> str | None:
        """
        Register bridges, drain pending queues when possible, resolve passport.

        Returns normalized passport string when the fragment can be tied to an employee
        candidate; ``None`` if the fragment stays pending (soft orphan path handled upstream).
        """
        canonical_fragment = self._canonicalize_fragment(fragment)
        self.resolver.register_identity_bridges(canonical_fragment)

        name = canonical_fragment.get("name")
        last_name = canonical_fragment.get("last_name")
        fullname = canonical_fragment.get("fullname")

        if not fullname and name and last_name and len(str(last_name).strip()) > 3:
            fullname = f"{name} {last_name}"

        if fullname and canonical_fragment.get("passport"):
            self._retry_pending_by_name(fullname)

        if canonical_fragment.get("address") and canonical_fragment.get("fullname"):
            self._retry_pending_fragments(str(canonical_fragment.get("address")))

        passport = self.resolver.resolve_passport(canonical_fragment)

        if not passport:
            if canonical_fragment.get("fullname"):
                self._save_pending_by_name(canonical_fragment)
            else:
                self._save_pending_fragment(canonical_fragment)
            return None

        self._accumulate(passport, canonical_fragment)
        return passport

    def get_serialized_state(self, passport: str) -> dict:
        np = normalize_passport(passport) or passport
        raw = self.redis.get(f"passport:{np}:domains")
        if not raw:
            return {}
        domains = json.loads(raw)
        return {
            "passport": np,
            "personal_data": domains.get("personal_data", {}),
            "location_data": domains.get("location_data", {}),
            "professional_data": domains.get("professional_data", {}),
            "bank_data": domains.get("bank_data", {}),
            "net_data": domains.get("net_data", {}),
            "unmapped_data": domains.get("unmapped_data", {}),
            "is_complete": self.resolver.is_complete(np),
        }

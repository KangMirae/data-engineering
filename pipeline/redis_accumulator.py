# pipeline/redis_accumulator.py
import json
from loguru import logger
from core.database import get_redis_client
from pipeline.redis_identity import IdentityResolver

TTL_SECONDS = 1800

# Campos exactos según lo observado en MongoDB
FIELD_DOMAIN_MAP = {
    # Personal
    "name":          "personal_data",
    "lastname":      "personal_data",
    "fullname":      "personal_data",
    "sex":           "personal_data",
    "telfnumber":    "personal_data",
    "passport":      "personal_data",
    "e-mail":        "personal_data",
    "email":         "personal_data",

    # Location
    "city":          "location_data",
    "address":       "location_data",

    # Professional
    "company":           "professional_data",
    "company adress":    "professional_data",
    "company address":   "professional_data",
    "company telfnumber":"professional_data",
    "company e-mail":    "professional_data",
    "job":               "professional_data",

    # Bank
    "IBAN":    "bank_data",    # ← mayúscula, así viene en Mongo
    "salary":  "bank_data",

    # Net
    "IPv4":    "net_data",     # ← mayúscula, así viene en Mongo
}

class RedisAccumulator:
    def __init__(self):
        self.resolver = IdentityResolver()
        self.redis = get_redis_client()

    def classify_fragment(self, fragment: dict) -> dict:
        buckets = {}
        for field, value in fragment.items():
            domain = FIELD_DOMAIN_MAP.get(field, "unmapped_data")
            if domain not in buckets:
                buckets[domain] = {}
            buckets[domain][field] = value
        return buckets

    def process_fragment(self, fragment: dict):
        # 1. Registrar puentes
        self.resolver.register_identity_bridges(fragment)

        # 2. Resolver identidad
        passport = self.resolver.resolve_passport(fragment)
        if not passport:
            return None

        # 3. Deep merge del fragmento completo
        self.resolver.deep_merge(passport, fragment)

        # 4. Guardar clasificación por dominios
        classified = self.classify_fragment(fragment)
        domain_key = f"domains:{passport}"
        raw = self.redis.get(domain_key)
        existing = json.loads(raw) if raw else {}
        for domain, fields in classified.items():
            if domain not in existing:
                existing[domain] = {}
            existing[domain].update(fields)
        self.redis.set(domain_key, json.dumps(existing), ex=TTL_SECONDS)

        # 5. Marcar dominios
        for field in fragment.keys():
            if domain := FIELD_DOMAIN_MAP.get(field):
                self.resolver.update_domain_status(passport, domain)

        logger.info(
            f"📦 passport={passport} | dominios={self.resolver.get_domain_status(passport)} | "
            f"completo={self.resolver.is_complete(passport)}"
        )

        return passport

    def get_serialized_state(self, passport: str) -> dict:
        raw = self.redis.get(f"domains:{passport}")
        if not raw:
            return {}
        domains = json.loads(raw)
        return {
            "passport":          passport,
            "personal_data":     domains.get("personal_data", {}),
            "location_data":     domains.get("location_data", {}),
            "professional_data": domains.get("professional_data", {}),
            "bank_data":         domains.get("bank_data", {}),
            "net_data":          domains.get("net_data", {}),
            "unmapped_data":     domains.get("unmapped_data", {}),
            "is_complete":       self.resolver.is_complete(passport),
        }
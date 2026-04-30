# pipeline/redis_identity.py
import json
from loguru import logger
from core.database import get_redis_client

TTL_SECONDS = 1800  # 30 minutos

class IdentityResolver:
    def __init__(self):
        self.redis = get_redis_client()

    def register_identity_bridges(self, passport: str, fullname: str = None, address: str = None):
        """Guarda los mapas puente en Redis."""
        if passport and fullname:
            key = f"map:name_to_pass:{fullname}"
            self.redis.set(key, passport, ex=TTL_SECONDS)
            logger.debug(f"🔗 Bridge saved: name '{fullname}' → passport '{passport}'")

        if address and fullname:
            key = f"map:addr_to_name:{address}"
            self.redis.set(key, fullname, ex=TTL_SECONDS)
            logger.debug(f"🔗 Bridge saved: address '{address}' → name '{fullname}'")
    
    def resolve_passport(self, fragment: dict) -> str | None:
        """Busca el passport usando los mapas puente (passport > nombre > dirección)."""
        if passport := fragment.get("passport"):
            return passport

        if fullname := fragment.get("fullname"):
            key = f"map:name_to_pass:{fullname}"
            if passport := self.redis.get(key):
                return passport

        if address := fragment.get("address"):
            name_key = f"map:addr_to_name:{address}"
            if fullname := self.redis.get(name_key):
                pass_key = f"map:name_to_pass:{fullname}"
                if passport := self.redis.get(pass_key):
                    return passport
        return None
    
    def get_state(self, passport: str) -> dict:
        raw = self.redis.get(f"state:{passport}")
        return json.loads(raw) if raw else {}

    def deep_merge(self, passport: str, new_fields: dict):
        current = self.get_state(passport)
        for key, value in new_fields.items():
            if value is not None and (key not in current or current[key] is None):
                current[key] = value
        self.redis.set(f"state:{passport}", json.dumps(current), ex=TTL_SECONDS)
        return current

    def update_domain_status(self, passport: str, domain: str):
        key = f"status:{passport}"
        self.redis.sadd(key, domain)
        self.redis.expire(key, TTL_SECONDS)

    def is_complete(self, passport: str) -> bool:
        required = {"personal_data", "location_data", "professional_data", "bank_data", "net_data"}
        arrived = self.redis.smembers(f"status:{passport}")
        return required.issubset(arrived)
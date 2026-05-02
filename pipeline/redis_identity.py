# pipeline/redis_identity.py
import json
from loguru import logger
from core.database import get_redis_client

TTL_SECONDS = 1800

class IdentityResolver:
    def __init__(self):
        self.redis = get_redis_client()

    def register_identity_bridges(self, fragment: dict):
        passport  = fragment.get("passport")
        name      = fragment.get("name")
        last_name = fragment.get("last_name")
        fullname  = fragment.get("fullname")
        address   = fragment.get("address")

        # Solo construir fullname si tenemos ambos Y el apellido es completo
        if name and last_name and not fullname:
            if len(last_name.strip()) > 3:
                fullname = f"{name} {last_name}"

        # Puente 1: fullname → passport
        if passport and fullname:
            self.redis.set(f"map:name_to_pass:{fullname}", passport, ex=TTL_SECONDS)
            logger.info(f"🔗 Bridge name→pass: {fullname} → {passport}")

        # Puente 2: address → fullname
        if address and fullname:
            self.redis.set(f"map:addr_to_name:{address}", fullname, ex=TTL_SECONDS)
            logger.info(f"📍 Bridge addr→name: {address} → {fullname}")

    def resolve_passport(self, fragment: dict) -> str | None:
        # Nivel 1: viene passport directo (Personal, Bank)
        if p := fragment.get("passport"):
            return p

        # Nivel 2: viene fullname → buscar passport (Location, Professional)
        fullname  = fragment.get("fullname")
        name      = fragment.get("name")
        last_name = fragment.get("last_name")

        if not fullname and name and last_name:
            if len(last_name.strip()) > 3:
                fullname = f"{name} {last_name}"

        if fullname:
            if p := self.redis.get(f"map:name_to_pass:{fullname}"):
                return p

        # Nivel 3: viene solo address → fullname → passport (Net Data)
        if addr := fragment.get("address"):
            if fn := self.redis.get(f"map:addr_to_name:{addr}"):
                if p := self.redis.get(f"map:name_to_pass:{fn}"):
                    return p

        return None

    def deep_merge(self, passport: str, new_fields: dict):
        key = f"state:{passport}"
        raw = self.redis.get(key)
        current = json.loads(raw) if raw else {}
        for k, v in new_fields.items():
            if v is not None and (k not in current or current[k] is None):
                current[k] = v
        self.redis.set(key, json.dumps(current), ex=TTL_SECONDS)
        return current

    def get_state(self, passport: str) -> dict:
        raw = self.redis.get(f"state:{passport}")
        return json.loads(raw) if raw else {}

    def update_domain_status(self, passport: str, domain: str):
        key = f"status:{passport}"
        self.redis.sadd(key, domain)
        self.redis.expire(key, TTL_SECONDS)

    def get_domain_status(self, passport: str) -> set:
        return self.redis.smembers(f"status:{passport}")

    def is_complete(self, passport: str) -> bool:
        required = {"personal_data", "location_data", "professional_data", "bank_data", "net_data"}
        return required.issubset(self.get_domain_status(passport))
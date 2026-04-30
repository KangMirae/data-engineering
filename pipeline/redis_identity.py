# pipeline/redis_identity.py
import json
from loguru import logger
from core.database import get_redis_client

TTL_SECONDS = 1800  # 30 minutos

class IdentityResolver:
    def __init__(self):
        self.redis = get_redis_client()

    def _get_fullname(self, fragment: dict) -> str | None:
        """Extrae o construye el Fullname según el esquema."""
        if fn := fragment.get("Fullname"): return fn
        name = fragment.get("Name")
        last = fragment.get("Lastname")
        if name and last:
            return f"{name} {last}"
        return None

    def register_identity_bridges(self, fragment: dict):
        """Crea los mapas basándose en los esquemas reales (Issue #11)."""
        passport = fragment.get("Passport")
        fullname = self._get_fullname(fragment)
        address = fragment.get("Address")

        # PUENTE A: Nombre -> Pasaporte (Útil para esquemas Location/Professional)
        if passport and fullname:
            self.redis.set(f"map:name_to_pass:{fullname}", passport, ex=TTL_SECONDS)
            logger.debug(f"🔗 Bridge: {fullname} -> {passport}")

        # PUENTE B: Dirección -> Nombre (Útil para esquema Net Data)
        if address and fullname:
            self.redis.set(f"map:addr_to_name:{address}", fullname, ex=TTL_SECONDS)
            logger.debug(f"📍 Bridge: {address} -> {fullname}")

    def resolve_passport(self, fragment: dict) -> str | None:
        """Resuelve la identidad en cascada: Passport > Name > Address."""
        # 1. Directo (Personal / Bank)
        if p := fragment.get("Passport"): return p

        # 2. Por Nombre (Location / Professional)
        if fn := self._get_fullname(fragment):
            if p := self.redis.get(f"map:name_to_pass:{fn}"):
                return p

        # 3. Por Dirección (Net Data)
        if addr := fragment.get("Address"):
            if name := self.redis.get(f"map:addr_to_name:{addr}"):
                if p := self.redis.get(f"map:name_to_pass:{name}"):
                    return p
        return None

    def get_state(self, passport: str) -> dict:
        raw = self.redis.get(f"state:{passport}")
        return json.loads(raw) if raw else {}

    def deep_merge(self, passport: str, new_fields: dict):
        current = self.get_state(passport)
        # Limpiamos campos internos de Kafka para el estado final
        filtered = {k: v for k, v in new_fields.items() if not k.startswith('_')}
        current.update(filtered) 
        self.redis.set(f"state:{passport}", json.dumps(current), ex=TTL_SECONDS)
        return current

    def update_domain_status(self, passport: str, domain: str):
        self.redis.sadd(f"status:{passport}", domain)
        self.redis.expire(f"status:{passport}", TTL_SECONDS)
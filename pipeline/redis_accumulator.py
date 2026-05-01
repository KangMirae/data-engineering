# pipeline/redis_accumulator.py
import json
from loguru import logger
from core.database import get_redis_client
from pipeline.redis_identity import IdentityResolver

TTL_SECONDS = 1800

FIELD_DOMAIN_MAP = {
    "name":               "personal_data",
    "lastname":           "personal_data",
    "fullname":           "personal_data",
    "sex":                "personal_data",
    "telfnumber":         "personal_data",
    "passport":           "personal_data",
    "e-mail":             "personal_data",
    "email":              "personal_data",
    "city":               "location_data",
    "address":            "location_data",
    "company":            "professional_data",
    "company adress":     "professional_data",
    "company address":    "professional_data",
    "company telfnumber": "professional_data",
    "company e-mail":     "professional_data",
    "job":                "professional_data",
    "IBAN":               "bank_data",
    "salary":             "bank_data",
    "IPv4":               "net_data",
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

    def _save_pending_fragment(self, fragment: dict):
        """
        Guarda fragmentos sin identidad resuelta para reintentarlos
        cuando llegue el puente que falta.
        Usa una lista en Redis: pending:addr:{address}
        """
        address = fragment.get("address")
        if address:
            key = f"pending:addr:{address}"
            # Añadir a una lista de pendientes para esta dirección
            self.redis.rpush(key, json.dumps(fragment))
            self.redis.expire(key, TTL_SECONDS)
            logger.debug(f"💾 Saved pending fragment for address: {address}")

    def _retry_pending_fragments(self, address: str):
        """
        Cuando se crea un puente addr→name, reintenta todos los fragmentos
        pendientes que tenían esa dirección.
        """
        key = f"pending:addr:{address}"
        pending = self.redis.lrange(key, 0, -1)

        if not pending:
            return

        logger.info(f"🔁 Retrying {len(pending)} pending fragments for address: {address}")

        for raw in pending:
            fragment = json.loads(raw)
            passport = self.resolver.resolve_passport(fragment)
            if passport:
                self._accumulate(passport, fragment)
                logger.info(f"✅ Pending fragment resolved → passport={passport}")

        # Limpiar la lista de pendientes ya procesados
        self.redis.delete(key)

    def _accumulate(self, passport: str, fragment: dict):
        """Lógica central de acumulación en Redis."""
        # Deep merge del estado plano
        self.resolver.deep_merge(passport, fragment)

        # Guardar clasificación por dominios
        classified = self.classify_fragment(fragment)
        domain_key = f"domains:{passport}"
        raw = self.redis.get(domain_key)
        existing = json.loads(raw) if raw else {}

        for domain, fields in classified.items():
            if domain not in existing:
                existing[domain] = {}
            existing[domain].update(fields)

        self.redis.set(domain_key, json.dumps(existing), ex=TTL_SECONDS)

        # Marcar dominios
        for field in fragment.keys():
            if domain := FIELD_DOMAIN_MAP.get(field):
                self.resolver.update_domain_status(passport, domain)

        logger.info(
            f"📦 passport={passport} | "
            f"dominios={self.resolver.get_domain_status(passport)} | "
            f"completo={self.resolver.is_complete(passport)}"
        )

    def process_fragment(self, fragment: dict):
        # 1. Registrar puentes
        address_before_bridge = fragment.get("address")
        self.resolver.register_identity_bridges(fragment)

        # Si se acaba de crear un puente addr→name, reintentar pendientes
        if address_before_bridge:
            name = fragment.get("name")
            lastname = fragment.get("lastname")
            if name and lastname:
                self._retry_pending_fragments(address_before_bridge)

        # 2. Resolver identidad
        passport = self.resolver.resolve_passport(fragment)

        if not passport:
            # Guardar como pendiente si tiene address (puede resolverse luego)
            self._save_pending_fragment(fragment)
            return None

        # 3. Acumular
        self._accumulate(passport, fragment)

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
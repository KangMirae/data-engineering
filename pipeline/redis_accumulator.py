# pipeline/redis_accumulator.py
import json
from loguru import logger
from core.database import get_redis_client
from pipeline.redis_identity import IdentityResolver

TTL_SECONDS = 1800

FIELD_DOMAIN_MAP = {
    # Personal
    "name":               "personal_data",
    "last_name":          "personal_data",
    "sex":                "personal_data",
    "telfnumber":         "personal_data",
    "passport":           "personal_data",
    "email":              "personal_data",
    "e-mail":             "personal_data",
    # Location
    "fullname":           "location_data",
    "city":               "location_data",
    "address":            "location_data",
    # Professional
    "company":            "professional_data",
    "company adress":     "professional_data",
    "company address":    "professional_data",
    "company telfnumber": "professional_data",
    "company e-mail":     "professional_data",
    "job":                "professional_data",
    # Bank
    "IBAN":               "bank_data",
    "salary":             "bank_data",
    # Net
    "IPv4":               "net_data",
}

class RedisAccumulator:
    def __init__(self):
        self.resolver = IdentityResolver()
        self.redis = get_redis_client()

    # ------------------------------------------------------------------ #
    # CLASIFICACIÓN                                                        #
    # ------------------------------------------------------------------ #

    def classify_fragment(self, fragment: dict) -> dict:
        buckets = {}
        for field, value in fragment.items():
            domain = FIELD_DOMAIN_MAP.get(field, "unmapped_data")
            if domain not in buckets:
                buckets[domain] = {}
            buckets[domain][field] = value
        return buckets

    # ------------------------------------------------------------------ #
    # PENDING POR DIRECCIÓN (Net Data sin puente aún)                     #
    # ------------------------------------------------------------------ #

    def _save_pending_fragment(self, fragment: dict):
        address = fragment.get("address")
        if address:
            key = f"pending:addr:{address}"
            self.redis.rpush(key, json.dumps(fragment))
            self.redis.expire(key, TTL_SECONDS)
            logger.debug(f"💾 Pending by address saved: {address}")

    def _retry_pending_fragments(self, address: str):
        key = f"pending:addr:{address}"
        pending = self.redis.lrange(key, 0, -1)
        if not pending:
            return
        logger.info(f"🔁 Retrying {len(pending)} pending for address: {address}")
        self.redis.delete(key)  # limpiar antes de procesar
        for raw in pending:
            fragment = json.loads(raw)
            passport = self.resolver.resolve_passport(fragment)
            if passport:
                self._accumulate(passport, fragment)
                logger.info(f"✅ Pending resolved → passport={passport}")
            else:
                # FIX: si aún no hay puente name→pass, re-encolar por nombre
                fullname = self.redis.get(f"map:addr_to_name:{address}")
                if fullname:
                    key_name = f"pending:name:{fullname}"
                    self.redis.rpush(key_name, raw)
                    self.redis.expire(key_name, TTL_SECONDS)
                    logger.debug(f"💾 Re-queued as name-pending: {fullname}")

    # ------------------------------------------------------------------ #
    # PENDING POR NOMBRE (Professional/Location sin puente aún)           #
    # ------------------------------------------------------------------ #

    def _save_pending_by_name(self, fragment: dict):
        fullname = fragment.get("fullname")
        if fullname:
            key = f"pending:name:{fullname}"
            self.redis.rpush(key, json.dumps(fragment))
            self.redis.expire(key, TTL_SECONDS)
            logger.debug(f"💾 Pending by name saved: {fullname}")

    def _retry_pending_by_name(self, fullname: str):
        key = f"pending:name:{fullname}"
        pending = self.redis.lrange(key, 0, -1)
        if not pending:
            return
        logger.info(f"🔁 Retrying {len(pending)} name-pending for: {fullname}")
        for raw in pending:
            fragment = json.loads(raw)
            passport = self.resolver.resolve_passport(fragment)
            if passport:
                self._accumulate(passport, fragment)
                logger.info(f"✅ Name-pending resolved → passport={passport}")
        self.redis.delete(key)

    # ------------------------------------------------------------------ #
    # ACUMULACIÓN CENTRAL                                                  #
    # ------------------------------------------------------------------ #

    def _accumulate(self, passport: str, fragment: dict):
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

        # Marcar dominios recibidos
        for field in fragment.keys():
            if domain := FIELD_DOMAIN_MAP.get(field):
                self.resolver.update_domain_status(passport, domain)

        logger.info(
            f"📦 passport={passport} | "
            f"dominios={self.resolver.get_domain_status(passport)} | "
            f"completo={self.resolver.is_complete(passport)}"
        )

    # ------------------------------------------------------------------ #
    # PIPELINE PRINCIPAL                                                   #
    # ------------------------------------------------------------------ #

    def process_fragment(self, fragment: dict) -> str | None:
        # 1. Registrar puentes
        self.resolver.register_identity_bridges(fragment)

        # 2. Si acaba de llegar un Personal (name + last_name + passport),
        #    reintentar pendientes que esperaban ese nombre
        name      = fragment.get("name")
        last_name = fragment.get("last_name")
        fullname  = fragment.get("fullname")

        if not fullname and name and last_name and len(last_name.strip()) > 3:
            fullname = f"{name} {last_name}"

        if fullname and fragment.get("passport"):
            self._retry_pending_by_name(fullname)

        # 3. Si acaba de llegar un Location (address + fullname),
        #    reintentar pendientes que esperaban esa dirección
        if fragment.get("address") and fragment.get("fullname"):
            self._retry_pending_fragments(fragment.get("address"))

        # 4. Resolver identidad
        passport = self.resolver.resolve_passport(fragment)

        if not passport:
            # Guardar como pendiente según el tipo de ancla disponible
            if fragment.get("fullname"):
                self._save_pending_by_name(fragment)
            else:
                self._save_pending_fragment(fragment)
            return None

        # 5. Acumular
        self._accumulate(passport, fragment)
        return passport

    # ------------------------------------------------------------------ #
    # SERIALIZACIÓN PARA POSTGRESQL                                        #
    # ------------------------------------------------------------------ #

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
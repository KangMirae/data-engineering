# pipeline/consumer.py
"""
Kafka consumer loop for HR fragments: Mongo raw persistence first, then validation and Redis assembly.

Order of guarantees (see DataProcessingPrinciples.md / AGENTS.md):
    1. Insert into MongoDB ``raw_messages`` before any processing branch.
    2. On duplicate (topic, partition, offset), skip processing (idempotent at-least-once).
    3. Run ``validate_classified_buckets`` before Redis merge / SQL enqueue (no invalid data in Postgres).
"""
from __future__ import annotations

import json
import os
import signal
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from confluent_kafka import Consumer, KafkaError
from loguru import logger

ROOT = Path(__file__).resolve().parents[1]
BACKEND = ROOT / "backend"
for _p in (str(ROOT), str(BACKEND)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from core.utils import (
    mask_address,
    mask_fullname,
    mask_passport,
    normalize_address,
    normalize_fullname,
    normalize_passport,
)
from pipeline.processor import IDENTITY_RESOLUTION_SUCCESS, MESSAGES_PROCESSED
from pipeline.processor import (
    RECONCILIATION_CROSS_STORE_REPAIRED_TOTAL,
    RECONCILIATION_RUNS_TOTAL,
    RECONCILIATION_STALE_PENDING_PROMOTED_TOTAL,
)
from core.domain_buckets import validate_classified_buckets
from pipeline.redis_accumulator import RedisAccumulator
from pipeline.sql_merge import FlushResult
from pipeline.storage_mongo import MongoStorage
from pipeline.storage_sql import SQLStorage


def _apply_sql_flush_results(mongo: MongoStorage, fr: FlushResult | None) -> None:
    if not fr:
        return
    for mid in fr.conflict_mongo_ids:
        mongo.update_processing(
            mid,
            processing_status="conflict",
            error_details="sensitive_field_conflict",
        )
    for mid in fr.matched_mongo_ids:
        mongo.update_processing(mid, processing_status="matched")


def infer_domain(payload: dict) -> str:
    """
    Heuristic label stored on the Mongo raw document (``domain`` field).

    Used for indexing and ops visibility only; authoritative domain validation happens
    via Pydantic after ``classify_fragment`` builds buckets.
    """
    has_ipv4 = bool(payload.get("IPv4") or payload.get("ipv4"))
    has_addr = bool(payload.get("address"))
    has_fn = bool(payload.get("fullname")) or (
        bool(payload.get("name")) and bool(payload.get("last_name"))
    )
    has_company = bool(payload.get("company"))
    has_pp = bool(payload.get("passport"))
    bankish = bool(
        payload.get("IBAN") or payload.get("iban") or payload.get("salary") is not None
    )

    if has_fn and has_company:
        return "professional"
    if has_addr and has_fn and not has_company:
        return "location"
    if has_ipv4 and has_addr and not has_fn and not has_company:
        return "net"
    if has_pp and (
        payload.get("name")
        or payload.get("last_name")
        or payload.get("email")
        or payload.get("fullname")
    ):
        return "personal"
    if has_pp and bankish:
        return "bank"
    if has_pp:
        return "personal"
    if has_fn:
        return "location"
    if has_addr:
        return "net"
    return "personal"


def _normalized_bridge_fields(payload: dict) -> tuple[str | None, str | None, str | None]:
    np = normalize_passport(payload.get("passport"))
    nf = normalize_fullname(payload.get("fullname"))
    if not nf and payload.get("name") and payload.get("last_name"):
        if len(str(payload["last_name"]).strip()) > 3:
            nf = normalize_fullname(f"{payload['name']} {payload['last_name']}")
    na = normalize_address(payload.get("address"))
    return np, nf, na


def _reconcile_stale_pending(mongo: MongoStorage, *, stale_seconds: int) -> int:
    cutoff = datetime.now(timezone.utc) - timedelta(seconds=max(1, stale_seconds))
    docs = mongo.find_reprocess_candidates(
        processing_statuses=["pending"],
        created_to=cutoff,
        limit=500,
    )
    moved = 0
    for d in docs:
        mid = str(d.get("_id"))
        payload = d.get("payload") or {}
        passport = payload.get("passport")
        fullname = payload.get("fullname")
        name = payload.get("name")
        last_name = payload.get("last_name")
        address = payload.get("address")
        has_identity = bool(passport or fullname or (name and last_name) or address)
        if has_identity:
            orphan_type = "soft_orphan"
            orphan_reason = "ttl_expired_without_passport"
            identity_key = "fullname" if (fullname or (name and last_name)) else "address"
            identity_val = (
                mask_fullname(str(fullname or f"{name} {last_name}").strip())
                if identity_key == "fullname"
                else mask_address(str(address)) if address else None
            )
        else:
            orphan_type = "hard_orphan"
            orphan_reason = "no_anchor_key"
            identity_key = None
            identity_val = None
        mongo.update_processing(
            mid,
            processing_status="orphan",
            orphan_type=orphan_type,
            orphan_reason=orphan_reason,
        )
        logger.bind(
            type="orphan",
            mongo_id=mid,
            orphan_type=orphan_type,
            orphan_reason=orphan_reason,
            identity_key_used=identity_key,
            identity_value_masked=identity_val,
        ).warning("Orphan: stale pending promoted by TTL reconciliation")
        moved += 1
    return moved


def _reconcile_cross_store(mongo: MongoStorage, *, employee_limit: int = 500) -> int:
    """
    Repair Mongo statuses when PostgreSQL already confirms persisted ``source_ids``.
    """
    try:
        from hr_system.models import DataConflict, Employee
    except Exception as e:
        logger.error(f"Cross-store reconciliation unavailable: {e}")
        return 0

    repaired = 0
    employees = (
        Employee.objects.exclude(source_ids=[])
        .only("id", "source_ids")
        .order_by("id")[: max(1, employee_limit)]
    )
    for employee in employees:
        has_pending_conflict = DataConflict.objects.filter(
            employee=employee,
            status="pending",
        ).exists()
        if has_pending_conflict:
            continue
        for mid in employee.source_ids or []:
            raw = mongo.get_raw_by_id(str(mid))
            if not raw:
                continue
            st = raw.get("processing_status")
            if st in {"pending", "orphan", "failed"}:
                mongo.update_processing(
                    str(mid),
                    processing_status="matched",
                )
                repaired += 1
    return repaired


logger.remove()
logger.add(
    sys.stdout,
    format="<green>{time:HH:mm:ss}</green> | <level>{level}</level> | {message}",
    level="INFO",
)
logger.add(
    "logs/pipeline.json",
    format="{message}",
    serialize=True,
    level="INFO",
    rotation="100 MB",
    retention="3 years",
    compression=None,
)
logger.add(
    "logs/orphans.json",
    format="{message}",
    serialize=True,
    level="WARNING",
    rotation="100 MB",
    retention="3 years",
    compression=None,
    filter=lambda record: record["extra"].get("type") == "orphan",
)


class BufferedRawIngestor:
    """
    Polls Kafka, writes raw payloads to Mongo, validates buckets, resolves identity via Redis,
    and enqueues PostgreSQL micro-batches. Applies SQL flush results back to Mongo statuses.
    """

    def __init__(self):
        self.conf = {
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
            "group.id": os.getenv("KAFKA_GROUP_ID", "hr-raw-ingestor-v2"),
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
            "session.timeout.ms": 30000,
            "max.poll.interval.ms": 300000,
        }
        self.consumer = Consumer(self.conf)
        self.topic = os.getenv("KAFKA_TOPIC", "probando")

        self.storage = MongoStorage()
        self.sql_storage = SQLStorage()
        self.accumulator = RedisAccumulator()

        self.running = True
        self.sleep_time = float(os.getenv("PIPELINE_POLL_SLEEP", "0"))
        self.pending_ttl_seconds = int(os.getenv("PENDING_TTL_SECONDS", "60"))
        self._last_pending_reconcile_at = 0.0
        self.reconcile_interval_seconds = int(os.getenv("RECONCILE_INTERVAL_SECONDS", "3600"))
        self._last_hourly_reconcile_at = 0.0

    def stop(self, sig, frame):
        logger.info("Shutting down ingestor...")
        self.running = False

    def start(self):
        self.consumer.subscribe([self.topic])
        logger.info(f"Ingestor listening on topic={self.topic}")

        try:
            while self.running:
                now_mono = time.monotonic()
                if now_mono - self._last_pending_reconcile_at >= 5.0:
                    moved = _reconcile_stale_pending(
                        self.storage, stale_seconds=self.pending_ttl_seconds
                    )
                    RECONCILIATION_STALE_PENDING_PROMOTED_TOTAL.inc(moved)
                    self._last_pending_reconcile_at = now_mono
                if now_mono - self._last_hourly_reconcile_at >= self.reconcile_interval_seconds:
                    RECONCILIATION_RUNS_TOTAL.inc()
                    repaired = _reconcile_cross_store(self.storage)
                    RECONCILIATION_CROSS_STORE_REPAIRED_TOTAL.inc(repaired)
                    self._last_hourly_reconcile_at = now_mono
                msg = self.consumer.poll(timeout=1.0)

                if msg is None:
                    _apply_sql_flush_results(self.storage, self.sql_storage.tick_flush())
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    logger.error(f"Kafka error: {msg.error()}")
                    continue

                try:
                    raw_content = json.loads(msg.value().decode("utf-8"))
                    domain = infer_domain(raw_content)
                    np, nf, na = _normalized_bridge_fields(raw_content)

                    ins = self.storage.insert_raw(
                        raw_content,
                        msg.topic(),
                        msg.partition(),
                        msg.offset(),
                        domain=domain,
                        normalized_passport=np,
                        normalized_fullname=nf,
                        normalized_address=na,
                    )

                    if ins.duplicate_kafka:
                        MESSAGES_PROCESSED.inc()
                        continue

                    mongo_id = ins.mongo_id
                    assert mongo_id is not None

                    passport = raw_content.get("passport")
                    name = raw_content.get("name")
                    last_name = raw_content.get("last_name")
                    fullname = raw_content.get("fullname")
                    address = raw_content.get("address")
                    has_identity = bool(
                        passport or fullname or (name and last_name) or address
                    )

                    if not has_identity:
                        self.storage.update_processing(
                            mongo_id,
                            processing_status="orphan",
                            orphan_type="hard_orphan",
                            orphan_reason="no_anchor_key",
                        )
                        logger.bind(
                            type="orphan",
                            mongo_id=mongo_id,
                            orphan_type="hard_orphan",
                            orphan_reason="no_anchor_key",
                            identity_key_used=None,
                            identity_value_masked=None,
                        ).warning("Orphan: no identity anchor")
                        MESSAGES_PROCESSED.inc()
                        continue

                    buckets = self.accumulator.classify_fragment(raw_content)
                    ok, err = validate_classified_buckets(buckets)
                    if not ok:
                        self.storage.update_processing(
                            mongo_id,
                            processing_status="failed",
                            error_code="VALIDATION_ERROR",
                            error_details=err,
                        )
                        logger.bind(
                            mongo_id=mongo_id,
                            entity_id=None,
                            domain=domain,
                            processing_status="failed",
                            success=False,
                            error_code="VALIDATION_ERROR",
                            details=err,
                        ).error("Validation failed")
                        MESSAGES_PROCESSED.inc()
                        continue

                    resolved = self.accumulator.process_fragment(raw_content)

                    if passport:
                        entity_id = mask_passport(normalize_passport(str(passport)))
                    elif fullname:
                        entity_id = mask_fullname(str(fullname))
                    elif address:
                        entity_id = mask_address(str(address))
                    else:
                        entity_id = None

                    if resolved:
                        assert ins.created_at is not None
                        full_state = self.accumulator.get_serialized_state(resolved)
                        fr = self.sql_storage.enqueue_save(
                            full_state, mongo_id, ins.created_at
                        )
                        self.storage.update_processing(
                            mongo_id, processing_status="pending"
                        )
                        _apply_sql_flush_results(self.storage, fr)
                        IDENTITY_RESOLUTION_SUCCESS.inc()
                        proc_status = "pending"
                        success = True
                    else:
                        self.storage.update_processing(
                            mongo_id, processing_status="pending"
                        )
                        proc_status = "pending"
                        success = True

                    log_entity = (
                        mask_passport(normalize_passport(resolved))
                        if resolved
                        else entity_id
                    )

                    log_status = (
                        self.storage.get_processing_status(mongo_id) or proc_status
                    )

                    logger.bind(
                        mongo_id=mongo_id,
                        entity_id=log_entity,
                        domain=domain,
                        processing_status=log_status,
                        success=success,
                        error_code=None,
                        details=None,
                    ).info("pipeline_event")

                    if self.sleep_time > 0:
                        time.sleep(self.sleep_time)
                    MESSAGES_PROCESSED.inc()

                except Exception as e:
                    logger.error(f"Failed to process message: {e}")

        finally:
            _apply_sql_flush_results(self.storage, self.sql_storage.flush_all())
            self.consumer.close()
            logger.info("Ingestor stopped.")


def run_ingestor_forever() -> None:
    """Run the Kafka ingestor until SIGINT/SIGTERM (issue #14 entry point)."""
    ingestor = BufferedRawIngestor()
    signal.signal(signal.SIGINT, ingestor.stop)
    signal.signal(signal.SIGTERM, ingestor.stop)
    ingestor.start()


if __name__ == "__main__":
    run_ingestor_forever()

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


logger.remove()
logger.add(
    sys.stdout,
    format="<green>{time:HH:mm:ss}</green> | <level>{level}</level> | {message}",
    level="INFO",
)
logger.add("logs/pipeline.json", format="{message}", serialize=True, level="INFO")
logger.add(
    "logs/orphans.json",
    format="{message}",
    serialize=True,
    level="WARNING",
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

    def stop(self, sig, frame):
        logger.info("Shutting down ingestor...")
        self.running = False

    def start(self):
        self.consumer.subscribe([self.topic])
        logger.info(f"Ingestor listening on topic={self.topic}")

        try:
            while self.running:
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

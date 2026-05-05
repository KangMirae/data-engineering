# pipeline/storage_mongo.py
"""
MongoDB access for the ``hr_pro.raw_messages`` collection: raw insert, status updates, indexes.

Indexes match [DataProcessingPrinciples](../DataProcessingPrinciples.md): unique Kafka coordinate and orphan look-up keys.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

from bson import ObjectId
from loguru import logger
from pymongo.errors import DuplicateKeyError

from core.database import get_mongo_client


@dataclass
class RawInsertResult:
    """Outcome of inserting a Kafka message into raw_messages."""

    mongo_id: str | None
    duplicate_kafka: bool
    created_at: datetime | None = None


class MongoStorage:
    """Ensures indexes exist and exposes insert + processing_status mutation helpers."""

    def __init__(self):
        self.client = get_mongo_client()
        self.db = self.client["hr_pro"]
        self.collection = self.db["raw_messages"]
        self._setup_indexes()

    def _setup_indexes(self):
        try:
            self.collection.create_index(
                [("topic", 1), ("partition", 1), ("offset", 1)],
                unique=True,
                name="uq_kafka_coordinate",
            )
            self.collection.create_index(
                [
                    ("processing_status", 1),
                    ("orphan_type", 1),
                    ("normalized_fullname", 1),
                    ("domain", 1),
                ],
                name="idx_lookup_fullname",
            )
            self.collection.create_index(
                [
                    ("processing_status", 1),
                    ("orphan_type", 1),
                    ("normalized_address", 1),
                    ("domain", 1),
                ],
                name="idx_lookup_address",
            )
            self.collection.create_index(
                [("processing_status", 1), ("created_at", 1)],
                name="idx_pending_cleanup",
            )
            self.collection.create_index(
                [("processing_status", 1), ("retry_count", 1), ("created_at", 1)],
                name="idx_reprocessing",
            )
            logger.info("MongoDB raw_messages indexes ensured")
        except Exception as e:
            logger.error(f"MongoDB index setup failed: {e}")

    def insert_raw(
        self,
        raw_payload: dict,
        topic: str,
        partition: int,
        offset: int,
        *,
        domain: str,
        normalized_passport: str | None = None,
        normalized_fullname: str | None = None,
        normalized_address: str | None = None,
    ) -> RawInsertResult:
        """
        Insert one Kafka message as ``processing_status=raw``.

        Duplicate (topic, partition, offset) raises ``DuplicateKeyError`` internally and returns
        ``RawInsertResult(duplicate_kafka=True)`` so the caller can skip processing.
        """
        now = datetime.now(timezone.utc)
        document = {
            "payload": raw_payload,
            "topic": topic,
            "partition": partition,
            "offset": offset,
            "domain": domain,
            "processing_status": "raw",
            "orphan_type": None,
            "orphan_reason": None,
            "identity_key_used": None,
            "identity_value": None,
            "normalized_passport": normalized_passport,
            "normalized_fullname": normalized_fullname,
            "normalized_address": normalized_address,
            "validation_status": None,
            "error_code": None,
            "error_details": None,
            "pg_record_id": None,
            "retry_count": 0,
            "processed_at": None,
            "created_at": now,
        }
        try:
            res = self.collection.insert_one(document)
            return RawInsertResult(
                mongo_id=str(res.inserted_id),
                duplicate_kafka=False,
                created_at=now,
            )
        except DuplicateKeyError:
            logger.warning(
                "Duplicate Kafka coordinate ignored",
                extra={
                    "topic": topic,
                    "partition": partition,
                    "offset": offset,
                },
            )
            return RawInsertResult(mongo_id=None, duplicate_kafka=True)
        except Exception as e:
            logger.error(f"MongoDB insert failed: {e}")
            raise

    def update_processing(
        self,
        mongo_id: str,
        *,
        processing_status: str,
        error_code: str | None = None,
        error_details: str | None = None,
        orphan_type: str | None = None,
        orphan_reason: str | None = None,
        validation_status: str | None = None,
    ) -> None:
        fields: dict = {
            "processing_status": processing_status,
            "processed_at": datetime.now(timezone.utc),
        }
        if error_code is not None:
            fields["error_code"] = error_code
        if error_details is not None:
            fields["error_details"] = error_details
        if orphan_type is not None:
            fields["orphan_type"] = orphan_type
        if orphan_reason is not None:
            fields["orphan_reason"] = orphan_reason
        if validation_status is not None:
            fields["validation_status"] = validation_status
        try:
            self.collection.update_one({"_id": ObjectId(mongo_id)}, {"$set": fields})
        except Exception as e:
            logger.error(f"MongoDB status update failed for {mongo_id}: {e}")

    def get_processing_status(self, mongo_id: str) -> str | None:
        try:
            doc = self.collection.find_one(
                {"_id": ObjectId(mongo_id)},
                {"processing_status": 1},
            )
            return doc.get("processing_status") if doc else None
        except Exception as e:
            logger.error(f"MongoDB read failed for {mongo_id}: {e}")
            return None

    def get_raw_by_id(self, mongo_id: str) -> dict | None:
        try:
            return self.collection.find_one({"_id": ObjectId(mongo_id)})
        except Exception as e:
            logger.error(f"MongoDB read raw failed for {mongo_id}: {e}")
            return None

    def increment_retry_count(self, mongo_id: str) -> None:
        try:
            self.collection.update_one(
                {"_id": ObjectId(mongo_id)},
                {"$inc": {"retry_count": 1}, "$set": {"processed_at": datetime.now(timezone.utc)}},
            )
        except Exception as e:
            logger.error(f"MongoDB retry_count increment failed for {mongo_id}: {e}")

    def find_reprocess_candidates(
        self,
        *,
        mongo_ids: list[str] | None = None,
        processing_statuses: list[str] | None = None,
        orphan_reason: str | None = None,
        domain: str | None = None,
        created_from: datetime | None = None,
        created_to: datetime | None = None,
        limit: int = 500,
        offset: int = 0,
        projection: dict | None = None,
        sort_field: str = "created_at",
        sort_direction: int = 1,
    ) -> list[dict]:
        try:
            q: dict = {}
            if mongo_ids:
                q["_id"] = {"$in": [ObjectId(mid) for mid in mongo_ids]}
            if processing_statuses:
                q["processing_status"] = {"$in": processing_statuses}
            if orphan_reason:
                q["orphan_reason"] = orphan_reason
            if domain:
                q["domain"] = domain
            if created_from or created_to:
                range_q: dict = {}
                if created_from:
                    range_q["$gte"] = created_from
                if created_to:
                    range_q["$lte"] = created_to
                q["created_at"] = range_q
            safe_limit = max(1, min(int(limit), 5000))
            direction = 1 if int(sort_direction) >= 0 else -1
            cur = (
                self.collection.find(q, projection)
                .sort(sort_field, direction)
                .skip(max(0, int(offset)))
                .limit(safe_limit)
            )
            return list(cur)
        except Exception as e:
            logger.error(f"MongoDB find reprocess candidates failed: {e}")
            return []

    def count_reprocess_candidates(
        self,
        *,
        mongo_ids: list[str] | None = None,
        processing_statuses: list[str] | None = None,
        orphan_reason: str | None = None,
        domain: str | None = None,
        created_from: datetime | None = None,
        created_to: datetime | None = None,
    ) -> int:
        try:
            q: dict = {}
            if mongo_ids:
                q["_id"] = {"$in": [ObjectId(mid) for mid in mongo_ids]}
            if processing_statuses:
                q["processing_status"] = {"$in": processing_statuses}
            if orphan_reason:
                q["orphan_reason"] = orphan_reason
            if domain:
                q["domain"] = domain
            if created_from or created_to:
                range_q: dict = {}
                if created_from:
                    range_q["$gte"] = created_from
                if created_to:
                    range_q["$lte"] = created_to
                q["created_at"] = range_q
            return int(self.collection.count_documents(q))
        except Exception as e:
            logger.error(f"MongoDB count reprocess candidates failed: {e}")
            return 0

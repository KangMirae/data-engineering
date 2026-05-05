"""
Manual reprocessing service for orphan/failed Mongo raw messages.

Source of reprocessing is strictly MongoDB raw_messages per DataProcessingPrinciples.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from hr_system.models import Employee
from pipeline.consumer import _apply_sql_flush_results, _normalized_bridge_fields, infer_domain
from pipeline.processor import REPROCESS_BATCHES_TOTAL
from pipeline.redis_accumulator import RedisAccumulator
from pipeline.storage_mongo import MongoStorage
from pipeline.storage_sql import SQLStorage
from core.domain_buckets import validate_classified_buckets
from core.utils import mask_address, mask_fullname, mask_passport, normalize_passport


@dataclass
class ReprocessSummary:
    selected_count: int = 0
    matched_count: int = 0
    pending_count: int = 0
    orphan_count: int = 0
    failed_count: int = 0
    conflict_count: int = 0
    skipped_count: int = 0


MAX_REPROCESS_BATCH_SIZE = 500
MAX_FILTER_SPAN_DAYS = 31


def _as_utc_start_day(raw: str | None) -> datetime | None:
    if not raw:
        return None
    d = datetime.strptime(raw, "%Y-%m-%d")
    return d.replace(tzinfo=timezone.utc)


def _as_utc_end_day(raw: str | None) -> datetime | None:
    if not raw:
        return None
    d = datetime.strptime(raw, "%Y-%m-%d")
    return d.replace(hour=23, minute=59, second=59, microsecond=999999, tzinfo=timezone.utc)


def _merge_summary(dst: ReprocessSummary, src: ReprocessSummary) -> None:
    dst.selected_count += src.selected_count
    dst.matched_count += src.matched_count
    dst.pending_count += src.pending_count
    dst.orphan_count += src.orphan_count
    dst.failed_count += src.failed_count
    dst.conflict_count += src.conflict_count
    dst.skipped_count += src.skipped_count


class OrphanReprocessingService:
    SORT_FIELDS = {
        "created_at": "created_at",
        "retry_count": "retry_count",
        "domain": "domain",
        "orphan_reason": "orphan_reason",
        "orphan_type": "orphan_type",
    }

    @classmethod
    def normalize_sort(cls, sort_by: str | None, sort_dir: str | None) -> tuple[str, int]:
        field = cls.SORT_FIELDS.get((sort_by or "").strip(), "created_at")
        direction = -1 if (sort_dir or "").strip().lower() == "desc" else 1
        return field, direction

    def __init__(self) -> None:
        self.mongo = MongoStorage()
        self.sql = SQLStorage()
        self.accumulator = RedisAccumulator()

    def _resolve_passport_from_processed_store(
        self,
        *,
        domain: str,
        normalized_fullname: str | None,
        normalized_address: str | None,
    ) -> tuple[str | None, str | None]:
        """
        Deterministic fallback for manual reprocessing when Redis bridges are absent.

        Returns ``(resolved_passport, orphan_reason_if_unresolved)``.
        """
        if domain in {"location", "professional"} and normalized_fullname:
            qs = (
                Employee.objects.filter(normalized_fullname=normalized_fullname)
                .values_list("passport", flat=True)
                .distinct()[:2]
            )
            matches = list(qs)
            if len(matches) == 1:
                return normalize_passport(matches[0]), None
            if len(matches) > 1:
                return None, "ambiguous_fullname_match"
            return None, "no_matching_record"

        if domain == "net" and normalized_address:
            qs = (
                Employee.objects.filter(normalized_address=normalized_address)
                .values_list("passport", flat=True)
                .distinct()[:2]
            )
            matches = list(qs)
            if len(matches) == 1:
                return normalize_passport(matches[0]), None
            if len(matches) > 1:
                return None, "ambiguous_address_match"
            return None, "no_matching_record"

        return None, "no_matching_record"

    def list_orphans(
        self,
        *,
        orphan_reason: str | None = None,
        domain: str | None = None,
        created_from: str | None = None,
        created_to: str | None = None,
        limit: int = 200,
        offset: int = 0,
        sort_by: str | None = None,
        sort_dir: str | None = None,
    ) -> list[dict[str, Any]]:
        sort_field, sort_direction = self.normalize_sort(sort_by, sort_dir)
        docs = self.mongo.find_reprocess_candidates(
            processing_statuses=["orphan"],
            orphan_reason=orphan_reason or None,
            domain=domain or None,
            created_from=_as_utc_start_day(created_from),
            created_to=_as_utc_end_day(created_to),
            limit=limit,
            offset=offset,
            sort_field=sort_field,
            sort_direction=sort_direction,
            projection={
                "_id": 1,
                "domain": 1,
                "orphan_type": 1,
                "orphan_reason": 1,
                "retry_count": 1,
                "created_at": 1,
                "payload.passport": 1,
                "payload.fullname": 1,
                "payload.address": 1,
            },
        )
        rows: list[dict[str, Any]] = []
        for d in docs:
            payload = d.get("payload") or {}
            passport = payload.get("passport")
            fullname = payload.get("fullname")
            address = payload.get("address")
            rows.append(
                {
                    "id": str(d.get("_id")),
                    "domain": d.get("domain"),
                    "orphan_type": d.get("orphan_type"),
                    "orphan_reason": d.get("orphan_reason"),
                    "retry_count": d.get("retry_count", 0),
                    "created_at": d.get("created_at"),
                    "entity_masked": (
                        mask_passport(normalize_passport(str(passport))) if passport else None
                    )
                    or (mask_fullname(str(fullname)) if fullname else None)
                    or (mask_address(str(address)) if address else None),
                }
            )
        return rows

    def count_orphans(
        self,
        *,
        orphan_reason: str | None = None,
        domain: str | None = None,
        created_from: str | None = None,
        created_to: str | None = None,
    ) -> int:
        return self.mongo.count_reprocess_candidates(
            processing_statuses=["orphan"],
            orphan_reason=orphan_reason or None,
            domain=domain or None,
            created_from=_as_utc_start_day(created_from),
            created_to=_as_utc_end_day(created_to),
        )

    def reprocess_selected(self, mongo_ids: list[str]) -> ReprocessSummary:
        unique_ids = [mid.strip() for mid in mongo_ids if mid and mid.strip()]
        out = ReprocessSummary()
        if not unique_ids:
            return out
        for i in range(0, len(unique_ids), MAX_REPROCESS_BATCH_SIZE):
            chunk_ids = unique_ids[i : i + MAX_REPROCESS_BATCH_SIZE]
            docs = self.mongo.find_reprocess_candidates(
                mongo_ids=chunk_ids,
                processing_statuses=["orphan", "failed"],
                limit=len(chunk_ids),
            )
            _merge_summary(out, self._reprocess_docs(docs))
            REPROCESS_BATCHES_TOTAL.inc()
        return out

    def reprocess_filtered(
        self,
        *,
        orphan_reason: str | None = None,
        domain: str | None = None,
        created_from: str | None = None,
        created_to: str | None = None,
        limit: int = MAX_REPROCESS_BATCH_SIZE,
    ) -> ReprocessSummary:
        if not (orphan_reason or domain or created_from or created_to):
            raise ValueError("At least one filter is required for bulk reprocessing.")

        created_from_dt = _as_utc_start_day(created_from)
        created_to_dt = _as_utc_end_day(created_to)
        if created_from_dt and created_to_dt:
            if created_to_dt < created_from_dt:
                raise ValueError("created_to must be on or after created_from.")
            if created_to_dt - created_from_dt > timedelta(days=MAX_FILTER_SPAN_DAYS):
                raise ValueError(f"Date range too large (max {MAX_FILTER_SPAN_DAYS} days).")

        out = ReprocessSummary()
        chunk_size = max(1, min(limit, MAX_REPROCESS_BATCH_SIZE))
        seen_ids: set[str] = set()
        while True:
            docs = self.mongo.find_reprocess_candidates(
                processing_statuses=["orphan", "failed"],
                orphan_reason=orphan_reason or None,
                domain=domain or None,
                created_from=created_from_dt,
                created_to=created_to_dt,
                limit=chunk_size,
                offset=0,
                projection={"_id": 1, "payload": 1, "domain": 1, "orphan_reason": 1, "created_at": 1},
            )
            if not docs:
                break
            filtered_docs = []
            for d in docs:
                mid = str(d.get("_id"))
                if mid in seen_ids:
                    continue
                seen_ids.add(mid)
                filtered_docs.append(d)
            if not filtered_docs:
                break
            _merge_summary(out, self._reprocess_docs(filtered_docs))
            REPROCESS_BATCHES_TOTAL.inc()
        return out

    def _reprocess_docs(self, docs: list[dict]) -> ReprocessSummary:
        out = ReprocessSummary(selected_count=len(docs))
        queued_ids: set[str] = set()
        for d in docs:
            mongo_id = str(d.get("_id"))
            payload = d.get("payload") or {}
            self.mongo.increment_retry_count(mongo_id)

            np, nf, na = _normalized_bridge_fields(payload)
            domain = d.get("domain") or infer_domain(payload)
            buckets = self.accumulator.classify_fragment(payload)
            ok, err = validate_classified_buckets(buckets)
            if not ok:
                self.mongo.update_processing(
                    mongo_id,
                    processing_status="failed",
                    error_code="VALIDATION_ERROR",
                    error_details=err,
                )
                out.failed_count += 1
                continue

            resolved = self.accumulator.process_fragment(payload)
            if not resolved:
                resolved, fallback_reason = self._resolve_passport_from_processed_store(
                    domain=domain,
                    normalized_fullname=nf,
                    normalized_address=na,
                )
                if resolved:
                    replay_payload = dict(payload)
                    replay_payload["passport"] = resolved
                    resolved = self.accumulator.process_fragment(replay_payload)
                orphan_reason = d.get("orphan_reason") or fallback_reason or "no_matching_record"
            if not resolved:
                self.mongo.update_processing(
                    mongo_id,
                    processing_status="orphan",
                    orphan_type="soft_orphan",
                    orphan_reason=orphan_reason,
                )
                out.orphan_count += 1
                continue

            source_created = d.get("created_at") or datetime.now(timezone.utc)
            fr = self.sql.enqueue_save(
                self.accumulator.get_serialized_state(resolved),
                mongo_id,
                source_created,
            )
            self.mongo.update_processing(mongo_id, processing_status="pending")
            _apply_sql_flush_results(self.mongo, fr)
            status = self.mongo.get_processing_status(mongo_id)
            if status == "matched":
                out.matched_count += 1
            elif status == "conflict":
                out.conflict_count += 1
            elif status == "pending":
                out.pending_count += 1
                queued_ids.add(mongo_id)
            else:
                out.skipped_count += 1
            # keep normalized fields fresh on raw doc for future lookups
            self.mongo.collection.update_one(
                {"_id": d["_id"]},
                {
                    "$set": {
                        "domain": domain,
                        "normalized_passport": np,
                        "normalized_fullname": nf,
                        "normalized_address": na,
                    }
                },
            )

        tail = self.sql.flush_all()
        _apply_sql_flush_results(self.mongo, tail)
        # Some rows can be counted as pending before final flush_all() updates Mongo statuses.
        # Reconcile counters so conflict/matched status is not under-reported.
        for mid in list(queued_ids):
            st = self.mongo.get_processing_status(mid)
            if st == "matched":
                out.pending_count = max(0, out.pending_count - 1)
                out.matched_count += 1
            elif st == "conflict":
                out.pending_count = max(0, out.pending_count - 1)
                out.conflict_count += 1
        return out

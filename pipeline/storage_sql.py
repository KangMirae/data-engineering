# pipeline/storage_sql.py
"""
PostgreSQL persistence from the pipeline process: micro-batched UPSERT and sensitive-field conflicts.

Bootstraps Django once (``django.setup()``) so ORM models match the Admin-facing schema. Flush rules:
``BATCH_SIZE`` / ``BATCH_MAX_AGE_SEC`` in ``pipeline/sql_merge.py``.
"""
from __future__ import annotations

import os
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from django.db import OperationalError, transaction
from loguru import logger

from core.utils import mask_passport, normalize_passport
from pipeline.sql_merge import (
    BATCH_MAX_AGE_SEC,
    BATCH_SIZE,
    FlushResult,
    PendingUpsert,
    derive_display_fields,
    merge_one_item_into_state,
    normalize_bank_dict,
)

__all__ = ["SQLStorage", "MicroBatchWriter", "FlushResult"]

_django_ready = False


def _configure_django() -> None:
    global _django_ready
    if _django_ready:
        return
    root = Path(__file__).resolve().parents[1]
    backend_dir = root / "backend"
    for p in (str(root), str(backend_dir)):
        if p not in sys.path:
            sys.path.insert(0, p)
    os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")
    import django

    django.setup()
    _django_ready = True


def _employee_model_to_state(emp) -> dict:
    return {
        "passport": emp.passport,
        "fullname": emp.fullname,
        "normalized_fullname": emp.normalized_fullname,
        "normalized_address": emp.normalized_address,
        "personal_data": dict(emp.personal_data or {}),
        "location_data": dict(emp.location_data or {}),
        "professional_data": dict(emp.professional_data or {}),
        "bank_data": normalize_bank_dict(dict(emp.bank_data or {})),
        "net_data": dict(emp.net_data or {}),
        "unmapped_data": dict(emp.unmapped_data or {}),
        "source_ids": list(emp.source_ids or []),
        "source_timestamps": dict(emp.source_timestamps or {}),
        "has_pending_conflicts": bool(emp.has_pending_conflicts),
    }


class MicroBatchWriter:
    """Buffers UPSERT operations; flush at 50 items or 1s age (AGENTS §3.9)."""

    def __init__(self) -> None:
        _configure_django()
        self._lock = threading.Lock()
        self._queue: list[PendingUpsert] = []
        self._first_enqueued_monotonic: float | None = None

    def enqueue(
        self,
        serialized_data: dict,
        source_mongo_id: str,
        source_created_at: datetime,
    ) -> FlushResult | None:
        """Append one upsert; flush when batch is full or stale. Returns flush result if a batch ran."""
        raw_p = serialized_data.get("passport")
        passport = normalize_passport(str(raw_p)) if raw_p else None
        if not passport:
            logger.warning("SQL batch: skip row without passport")
            return None

        if source_created_at.tzinfo is None:
            source_created_at = source_created_at.replace(tzinfo=timezone.utc)

        item = PendingUpsert(serialized_data, source_mongo_id, source_created_at)
        batch: list[PendingUpsert] | None = None
        with self._lock:
            self._queue.append(item)
            if self._first_enqueued_monotonic is None:
                self._first_enqueued_monotonic = time.monotonic()
            age = time.monotonic() - self._first_enqueued_monotonic
            if len(self._queue) >= BATCH_SIZE or age >= BATCH_MAX_AGE_SEC:
                batch = self._queue
                self._queue = []
                self._first_enqueued_monotonic = None

        if batch:
            return self._execute_batch_with_retries(batch)
        return None

    def tick_flush(self) -> FlushResult | None:
        batch: list[PendingUpsert] | None = None
        with self._lock:
            if not self._queue or self._first_enqueued_monotonic is None:
                return None
            if time.monotonic() - self._first_enqueued_monotonic < BATCH_MAX_AGE_SEC:
                return None
            batch = self._queue
            self._queue = []
            self._first_enqueued_monotonic = None
        return self._execute_batch_with_retries(batch) if batch else None

    def flush_all(self) -> FlushResult | None:
        with self._lock:
            if not self._queue:
                return None
            batch = self._queue
            self._queue = []
            self._first_enqueued_monotonic = None
        return self._execute_batch_with_retries(batch)

    def _execute_batch_with_retries(self, batch: list[PendingUpsert]) -> FlushResult:
        last_err: Exception | None = None
        for attempt in range(3):
            try:
                return self._execute_batch(batch)
            except OperationalError as e:
                last_err = e
                wait = 0.5 * (2**attempt)
                logger.warning(
                    f"SQL batch flush DB retry {attempt + 1}/3 after {e}; sleeping {wait}s"
                )
                time.sleep(wait)
        logger.error(f"SQL batch flush failed after retries: {last_err}")
        raise last_err if last_err else RuntimeError("batch failed")

    def _execute_batch(self, batch: list[PendingUpsert]) -> FlushResult:
        from hr_system.models import DataConflict, Employee

        by_passport: dict[str, list[PendingUpsert]] = {}
        for it in batch:
            p = normalize_passport(str(it.serialized_data.get("passport")))
            if not p:
                continue
            by_passport.setdefault(p, []).append(it)

        out = FlushResult()
        for passport, items in by_passport.items():
            emp = Employee.objects.filter(passport=passport).first()
            state = _employee_model_to_state(emp) if emp else {"passport": passport}
            state.setdefault("personal_data", {})
            state.setdefault("location_data", {})
            state.setdefault("professional_data", {})
            state.setdefault("bank_data", {})
            state.setdefault("net_data", {})
            state.setdefault("unmapped_data", {})
            state.setdefault("source_ids", [])
            state.setdefault("source_timestamps", {})

            conflict_events: list[dict] = []
            matched: set[str] = set()
            conflict_ids: set[str] = set()

            for it in sorted(items, key=lambda x: x.source_created_at):
                ev = merge_one_item_into_state(
                    state,
                    it.serialized_data,
                    it.source_created_at,
                    it.source_mongo_id,
                )
                if ev:
                    conflict_ids.add(it.source_mongo_id)
                    conflict_events.extend(ev)
                else:
                    matched.add(it.source_mongo_id)

            derive_display_fields(state)

            had_prior = bool(emp and emp.has_pending_conflicts)
            state["has_pending_conflicts"] = had_prior or bool(conflict_events)

            with transaction.atomic():
                obj, was_created = Employee.objects.update_or_create(
                    passport=passport,
                    defaults={
                        "fullname": state.get("fullname"),
                        "normalized_fullname": state.get("normalized_fullname"),
                        "normalized_address": state.get("normalized_address"),
                        "personal_data": state["personal_data"],
                        "location_data": state["location_data"],
                        "professional_data": state["professional_data"],
                        "bank_data": state["bank_data"],
                        "net_data": state["net_data"],
                        "unmapped_data": state["unmapped_data"],
                        "source_ids": state["source_ids"],
                        "source_timestamps": state["source_timestamps"],
                        "has_pending_conflicts": state["has_pending_conflicts"],
                    },
                )
                for ev in conflict_events:
                    DataConflict.objects.create(
                        employee=obj,
                        field_name=ev["field_name"],
                        old_value=ev.get("old_value"),
                        new_value=ev.get("new_value"),
                        source_mongo_id=ev.get("source_mongo_id"),
                        source_domain=ev.get("source_domain"),
                        status="pending",
                    )

            out.matched_mongo_ids.extend(sorted(matched))
            out.conflict_mongo_ids.extend(sorted(conflict_ids))

            logger.info(
                f"SQL batch: upsert employee {mask_passport(passport)} "
                f"(created={was_created}, conflicts={len(conflict_events)})"
            )

        return out


class SQLStorage:
    """Facade over MicroBatchWriter (issue #13)."""

    def __init__(self) -> None:
        self._writer = MicroBatchWriter()

    def enqueue_save(
        self,
        serialized_data: dict,
        source_mongo_id: str,
        source_created_at: datetime,
    ) -> FlushResult | None:
        return self._writer.enqueue(serialized_data, source_mongo_id, source_created_at)

    def tick_flush(self) -> FlushResult | None:
        return self._writer.tick_flush()

    def flush_all(self) -> FlushResult | None:
        return self._writer.flush_all()

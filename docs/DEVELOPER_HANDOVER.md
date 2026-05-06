# Developer handover — HR Insights data pipeline

This document is the **primary handover guide** for engineers taking over the repository after delivery. It complements:

| Document | Role |
|----------|------|
| [DataProcessingPrinciples.md](../DataProcessingPrinciples.md) | **Non-negotiable data rules** (identity chain, sensitive fields, idempotency). |
| [ARQUITECTURA_SOLUCION.md](ARQUITECTURA_SOLUCION.md) | Spanish architecture / design decisions (slides, stakeholders). |
| [README.md](../README.md) | End-to-end **runbook** (Spanish) for evaluators and local setup. |
| [PROYECTO_TREE_MAP.md](PROYECTO_TREE_MAP.md) | Detailed repository tree and responsibilities by folder/file. |

**All new inline comments and docstrings in source code must be written in English** (team convention for maintainability).

---

## 1. What this system does

1. **Consumes** Kafka messages (at-least-once).
2. **Persists every payload** to MongoDB `hr_pro.raw_messages` with a unique `(topic, partition, offset)` before downstream processing.
3. **Classifies** fields into domain buckets, **normalizes** bridge keys, **validates** with Pydantic (`core/schemas.py`).
4. Canonicalizes person-name fields (`fullname`, `name`, `last_name`) before Redis accumulation (leading honorifics removed by fixed list in `core/utils.py`).
5. **Stages** merged fragments in **Redis** (TTL policy remains aligned with principles; see `pipeline/redis_*.py`).
6. **Flushes** validated employee states to **PostgreSQL** via **micro-batches** (50 rows or 1 second — `pipeline/sql_merge.py`).
7. Exposes **Django Admin** (full data for HR, including orphan reprocessing entry points) and **read-only masked REST** for safer integration.
8. Reprocessing guards are enforced in service layer: at least one filter for bulk runs, max date span, and chunked processing (500 per cycle).
9. Manual reprocessing includes deterministic fallback against PostgreSQL bridge keys (unique `normalized_fullname` / `normalized_address`) when Redis bridge keys are unavailable.

**Single rule of thumb:** if a change conflicts with `DataProcessingPrinciples.md`, the change is wrong unless stakeholders amend the principles first.

---

## 2. Repository map (where to edit what)

| Path | Responsibility |
|------|----------------|
| `pipeline/consumer.py` | Kafka poll loop, Mongo raw insert, validation gate, calls accumulator + SQL enqueue. |
| `pipeline/main.py` | CLI entry: loads `.env`, optional Prometheus `/metrics` thread, starts `run_ingestor_forever`. |
| `pipeline/storage_mongo.py` | Raw insert, duplicate Kafka coordinate handling, `processing_status` updates, indexes. |
| `pipeline/redis_accumulator.py` | Field → domain bucket map, Redis keys per passport, pending queues for ordering edge cases. |
| `pipeline/redis_identity.py` | Bridge keys `fullname:{n}→passport`, `address:{n}→normalized fullname` (identity chain support). |
| `pipeline/storage_sql.py` | Django ORM bootstrap from pipeline process, `MicroBatchWriter`, conflict rows. |
| `pipeline/sql_merge.py` | Pure merge logic + batch thresholds (unit-tested without Kafka). |
| `pipeline/processor.py` | Prometheus counters + HTTP metrics server only (not full “processor” naming legacy). |
| `core/schemas.py` | Pydantic domain models; `ConfigDict(extra="allow")` for `unmapped_data` paths. |
| `core/domain_buckets.py` | **`validate_classified_buckets`** — single validation entry used by pipeline **and** Django Admin form. |
| `core/utils.py` | Normalization + **masking** for logs/API (do not duplicate masking elsewhere). |
| `core/database.py` | Shared DB clients with retry decorator (3 attempts, exponential backoff). |
| `backend/hr_system/` | Models, Admin, forms, serializers, API viewsets, JSONForm schemas. |
| `scripts/check_infra.py` | Quick smoke: Postgres table, Mongo ping + indexes, Redis, Kafka TCP, `logs/`. |
| `tests/` | pytest; `DJANGO_SETTINGS_MODULE=config.settings_test` in `pyproject.toml`. |

---

## 3. Runtime flows

### 3.1 Happy-path pipeline (one message)

1. `BufferedRawIngestor.start()` polls Kafka.
2. `MongoStorage.insert_raw(...)` — on duplicate coordinate, increment metric and **skip** further work (idempotent).
3. If no identity anchor fields → Mongo `orphan` / `hard_orphan` / `no_anchor_key`.
4. `RedisAccumulator.classify_fragment` + `validate_classified_buckets` — on failure → Mongo `failed` / `VALIDATION_ERROR`, **no** SQL.
5. `RedisAccumulator.process_fragment` canonicalizes person-name fields and resolves passport via Redis bridges + pending queues.
6. On resolved passport → `SQLStorage.enqueue_save` + periodic `tick_flush` on idle polls → Postgres UPSERT + optional `DataConflict` rows.

### 3.2 Django vs pipeline

- **Pipeline** uses `psycopg2` + Django ORM inside `storage_sql.py` after `django.setup()` — keep `DJANGO_SETTINGS_MODULE` consistent with production settings when running the worker.
- **Admin edits** use `EmployeeAdminForm` which calls the **same** `validate_classified_buckets` as the pipeline.

---

## 4. Extension points (safe places to extend)

| Goal | Suggested approach |
|------|---------------------|
| New Kafka field → existing domain | Add mapping in `FIELD_DOMAIN_MAP` (`redis_accumulator.py`); extend Pydantic model in `core/schemas.py`; add tests. |
| New courteous / professional prefix for `fullname` | Extend `FULLNAME_LEADING_HONORIFICS` in `core/utils.py` and document in `DataProcessingPrinciples.md` §3.6.0; do **not** apply the same list to `normalize_address` (street names). |
| New domain | New model in `schemas.py`, wire into `validate_classified_buckets`, JSONField on `Employee` + migration + `json_schemas.py` widget schema. |
| New Admin filter | `filters.py` + register on ViewSet if exposed on API. |
| Observability | Extend `pipeline/processor.py` counters; update `monitoring/prometheus.yml`; provision Grafana under `monitoring/grafana/provisioning/` and dashboards in `monitoring/grafana/dashboards/`; keep labels PII-free per `DataProcessingPrinciples.md` §19.6–19.7. |

**Avoid:** fuzzy matching, merging net data by passport only, skipping Mongo raw insert, weakening sensitive-field conflict rules.

---

## 5. Testing and quality gates

```bash
# From repository root (after uv sync --all-groups)
uv run pytest tests/ -q
```

- Identity, SQL merge, Redis accumulator, Admin form, API masking, and schema tests live under `tests/`.

---

## 6. Configuration reference (pipeline + Django)

Loaded primarily from **repository root** `.env` (`python-dotenv` in several modules; Django also reads via `django-environ`).

| Variable | Typical use |
|----------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | Host broker address (e.g. `localhost:29092` with bundled Compose). |
| `KAFKA_TOPIC` | Consumer subscription (default in code: `probando`). |
| `KAFKA_GROUP_ID` | Consumer group id. |
| `POSTGRES_*` / `DATABASE_URL` | Postgres for Django and batch writer. |
| `MONGO_*` | MongoDB credentials and host. |
| `REDIS_*` | Redis connection. |
| `METRICS_PORT` / `--metrics-port` | Prometheus scrape port (default **8001** — avoids Django dev server on **8000**). |
| `MONGO_AUTH_SOURCE` | Mongo auth database when using user+password (default **admin**, e.g. root user in Docker Compose). |
| `PIPELINE_METRICS_URL` / `PROMETHEUS_READY_URL` / `GRAFANA_HEALTH_URL` | Overrides for `scripts/check_infra.py` HTTP probes (defaults: `127.0.0.1` ports 8001, 9090, 3000). |
| `SKIP_OBSERVABILITY_CHECKS` | Set to `1` / `true` to skip optional metrics/Prometheus/Grafana HTTP checks (e.g. CI). |

See `README.md` for the full operational sequence.

Unknown-value policy note:
- `sex` is canonicalized to `M` / `F` / `UNKNOWN` using a deterministic allowlist (e.g. `ND`, `N/A` -> `UNKNOWN`).
- Identity-critical fields (`passport`, person-name format) remain strict-fail where defined in principles.
- Mongo raw payload is never rewritten; mapping applies to processed state only.

---

## 7. Operational checklist (post-handover)

- [ ] Confirm unique Mongo index on `(topic, partition, offset)` exists in target environment.
- [ ] Run `scripts/check_infra.py` after deploy (optionally with full stack so HTTP probes to `/metrics`, Prometheus, and Grafana succeed).
- [ ] Confirm Prometheus scrapes the pipeline metrics port documented in `monitoring/prometheus.yml` (Compose: target `pipeline:8001`, aligned with `METRICS_PORT`).
- [ ] Confirm Grafana loads the bundled datasource and dashboard from `monitoring/grafana/provisioning/`.
- [ ] Run full `pytest` in CI on every change to `pipeline/` or `core/`.
- [ ] Validate Django Admin orphan reprocessing (`Reprocess selected` / `Reprocess filtered`) works for staff users and increments `retry_count`.
- [ ] Validate orphan reprocessing sorting (`created_at`, `retry_count`, `domain`, `orphan_reason`, `orphan_type`) and pagination keep filter context across navigation/actions.
- [ ] Validate stale `pending` rows are promoted to `orphan` and mirrored to `logs/orphans.json`.
- [ ] Validate cross-store reconciliation repairs Mongo statuses to `matched` when `source_ids` already confirm PostgreSQL persistence.
- [ ] Review `DataProcessingPrinciples.md` for any process change (reconciliation jobs, reprocessing UI) not yet implemented in code.

---

## 8. Issue #22 completion criteria (documentation)

- Source modules expose **English** module/class docstrings where behavior is non-obvious.
- This handover file + README runbook + principles doc give a new team **enough context to run, test, and extend** the system without oral transfer.

For questions that are **policy** (e.g. “can we merge X by Y?”), resolve against `DataProcessingPrinciples.md` first, then update this file if the implementation changes.

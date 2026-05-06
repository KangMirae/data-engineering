# 상황별 데이터 흐름 (HR Insights 파이프라인)

> **목적:** Kafka → MongoDB → 검증 → Redis → PostgreSQL → Admin 경로에서 발생할 수 있는 **모든 주요 상황**을 **예시**와 함께 설명하고, 코드의 **파일·함수**를 짚어 문서화한다.
> **정책 우선:** 본 문서와 충돌 시 [`DataProcessingPrinciples.md`](../DataProcessingPrinciples.md)가 우선한다.
>
> **스페인어판(동일 구조):** [`DATA_FLOW_BY_SCENARIO.md`](./DATA_FLOW_BY_SCENARIO.md)

---

## 목차

1. [모듈 빠른 맵](#1-모듈-빠른-맵)
2. [전역 논리 다이어그램](#2-전역-논리-다이어그램)
3. [컨슈머 연속 루프 (메시지 유/무)](#3-컨슈머-연속-루프-메시지-유무)
4. [Raw 저장 및 Kafka 멱등성](#4-raw-저장-및-kafka-멱등성)
5. [앵커 키 없음 (hard orphan)](#5-앵커-키-없음-hard-orphan)
6. [도메인 분류 (`infer_domain`)](#6-도메인-분류-infer_domain)
7. [Pydantic 검증 (`validate_classified_buckets`)](#7-pydantic-검증-validate_classified_buckets)
8. [신원 해석 및 Redis](#8-신원-해석-및-redis)
9. [Redis 대기 큐 (fullname / address)](#9-redis-대기-큐-fullname--address)
10. [PostgreSQL 마이크로 배치 적재](#10-postgresql-마이크로-배치-적재)
11. [SQL 단계 민감 충돌 (IBAN / salary)](#11-sql-단계-민감-충돌-iban--salary)
12. [인프라 오류 (Kafka, MongoDB, PostgreSQL)](#12-인프라-오류-kafka-mongodb-postgresql)
13. [정상 종료 (`flush_all`)](#13-정상-종료-flush_all)
14. [조정(reconcile): 오래된 `pending`](#14-조정reconcile-오래된-pending)
15. [조정: Mongo ↔ Postgres 크로스 스토어 복구](#15-조정-mongo--postgres-크로스-스토어-복구)
16. [수동 재처리 (Django Admin)](#16-수동-재처리-django-admin)
17. [Admin에서 충돌 해결 (`approve` / `ignore`)](#17-admin에서-충돌-해결-approve--ignore)
18. [REST API 및 마스킹 (읽기 전용)](#18-rest-api-및-마스킹-읽기-전용)
19. [Prometheus 메트릭 및 Loguru 로그](#19-prometheus-메트릭-및-loguru-로그)
20. [요약 매트릭스: 상황별 Mongo 최종 상태](#20-요약-매트릭스-상황별-mongo-최종-상태)

---

## 1. 모듈 빠른 맵

| 경로 | 주 역할 | 주요 함수 / 클래스 |
|------|----------|-------------------|
| `pipeline/main.py` | CLI: `.env` 로드, 선택적 메트릭, 인제스터 기동 | `main()`, `_start_metrics_daemon()`, `_ensure_logs_dir()` |
| `pipeline/consumer.py` | Kafka 루프, 오케스트레이션, 경량 조정 | `run_ingestor_forever()`, `BufferedRawIngestor.start()`, `infer_domain()`, `_normalized_bridge_fields()`, `_reconcile_stale_pending()`, `_reconcile_cross_store()`, `_apply_sql_flush_results()` |
| `pipeline/storage_mongo.py` | Raw, 인덱스, 상태, 재처리 조회 | `MongoStorage.__init__()`, `_setup_indexes()`, `insert_raw()`, `update_processing()`, `get_processing_status()`, `get_raw_by_id()`, `find_reprocess_candidates()`, `count_reprocess_candidates()`, `increment_retry_count()` |
| `pipeline/redis_accumulator.py` | 버킷 분류, Redis 병합, 대기 | `RedisAccumulator.classify_fragment()`, `_canonicalize_fragment()`, `process_fragment()`, `get_serialized_state()`, `_accumulate()`, `_save_pending_*`, `_retry_pending_*` |
| `pipeline/redis_identity.py` | fullname→passport, address→fullname 정확 매칭 브리지 | `IdentityResolver.register_identity_bridges()`, `resolve_passport()`, `deep_merge()`, `update_domain_status()`, `get_domain_status()`, `is_complete()` |
| `core/domain_buckets.py` | 도메인별 Pydantic 검증 | `validate_classified_buckets()` |
| `core/schemas.py` | `PersonalData`, `LocationData`, … 모델 | `validate_classified_buckets`에서 호출 |
| `core/utils.py` | 정규화·마스킹 | `normalize_passport`, `normalize_fullname`, `normalize_address`, `mask_*`, `strip_leading_honorific_prefixes`, … |
| `pipeline/storage_sql.py` | Postgres 마이크로 배치 (Django ORM) | `SQLStorage.enqueue_save()`, `tick_flush()`, `flush_all()`, `MicroBatchWriter.enqueue()`, `_execute_batch()`, `_configure_django()` |
| `pipeline/sql_merge.py` | 순수 병합 + 민감 필드 규칙 | `merge_one_item_into_state()`, `merge_bank_domain()`, `derive_display_fields()`, `BATCH_SIZE`, `BATCH_MAX_AGE_SEC` |
| `backend/hr_system/reprocessing.py` | Mongo 기준 orphan/failed 재처리 | `OrphanReprocessingService.list_orphans()`, `count_orphans()`, `reprocess_selected()`, `reprocess_filtered()`, `_reprocess_docs()`, `_resolve_passport_from_processed_store()` |
| `backend/hr_system/views.py` | 고아 재처리 UI용 HTTP | `reprocess_orphans_selected()`, `reprocess_orphans_filtered()`, … |
| `backend/hr_system/admin.py` | Admin 액션 (충돌·UI) | `DataConflictAdmin.approve_selected()`, `ignore_selected()`, … |
| `pipeline/processor.py` | HTTP `/metrics` (Prometheus) | `start_metrics_server()`, Counter들 |

---

## 2. 전역 논리 다이어그램

```mermaid
flowchart TD
  K[Kafka 메시지] --> C[consumer.BufferedRawIngestor.start]
  C --> M[MongoStorage.insert_raw raw]
  M -->|중복| SKIP[처리 스킵]
  M -->|신규| ANCH{신원 앵커?}
  ANCH -->|없음| HO[hard_orphan no_anchor_key]
  ANCH -->|있음| VAL[validate_classified_buckets]
  VAL -->|실패| F[failed VALIDATION_ERROR]
  VAL -->|성공| ACC[RedisAccumulator.process_fragment]
  ACC -->|passport 해석됨| SER[get_serialized_state]
  ACC -->|passport 없음| PEND[pending Redis 큐]
  SER --> Q[SQLStorage.enqueue_save]
  Q --> FL[tick_flush / 배치 flush]
  FL --> PG[(PostgreSQL employees)]
  FL --> MUP[Mongo matched/conflict 갱신]
```

---

## 3. 컨슈머 연속 루프 (메시지 유/무)

### 3.1. `while` 매 반복

**파일:** `pipeline/consumer.py`  
**함수:** `BufferedRawIngestor.start()`

1. 약 5초마다 (`_last_pending_reconcile_at`): `_reconcile_stale_pending(self.storage, stale_seconds=self.pending_ttl_seconds)` → §14.
2. `RECONCILE_INTERVAL_SECONDS`마다 (예: 1시간): `_reconcile_cross_store(self.storage)` → §15.
3. `msg = self.consumer.poll(timeout=1.0)` (`confluent_kafka.Consumer`).
4. `msg is None`: `self.sql_storage.tick_flush()` 및 `_apply_sql_flush_results(...)` → 시간 기준 마이크로 flush (§10).
5. `msg.error()`이 EOF가 아니면: 로그 후 `continue`.
6. 유효한 JSON 페이로드면: §4 이후 흐름.

**예:** Kafka 큐가 비어 있어도 `tick_flush()`와 조정 로직은 돌아가며, 새 메시지 없이 Postgres에 배치가 적재될 수 있다.

---

## 4. Raw 저장 및 Kafka 멱등성

### 4.1. 최초 삽입 성공

**상황:** `(topic, partition, offset)` 조합이 처음인 새 JSON.

**흐름:**

1. `json.loads(msg.value().decode("utf-8"))` → `raw_content`.
2. `infer_domain(raw_content)` → 휴리스틱 `domain` (Pydantic 대체 아님).
3. `_normalized_bridge_fields(raw_content)` → Mongo 인덱스용 `np, nf, na`.
4. `MongoStorage.insert_raw(...)` → `processing_status: "raw"` 문서.

**파일:** `consumer.py` (`infer_domain`, `_normalized_bridge_fields`, `insert_raw`); `storage_mongo.py` (`insert_raw`).

**예시 페이로드:** `{"passport":"AB1234567","name":"Ana","last_name":"García","email":"a@g.com"}` → 휴리스틱 `domain`은 보통 `personal`.

### 4.2. at-least-once 중복 (동일 offset)

**상황:** Kafka가 동일 `(topic, partition, offset)`을 재전달.

**흐름:**

1. `insert_raw`에서 `insert_one`; `DuplicateKeyError` → `RawInsertResult(duplicate_kafka=True)`.
2. `consumer`: `if ins.duplicate_kafka: MESSAGES_PROCESSED.inc(); continue` — 검증·Redis·SQL **없음**.

**파일:** `storage_mongo.py` (`insert_raw`, 고유 인덱스 `uq_kafka_coordinate`); `consumer.py`.

**예:** 프로듀서 중복 + `enable.auto.commit`으로 컨슈머가 다시 읽어도 결과는 동일(멱등).

### 4.3. Raw 삽입 치명적 실패

**상황:** Mongo 다운, 네트워크, 권한 등.

**흐름:** `insert_raw`가 로그 후 예외 전파; 메시지 `try`의 `except`에서 `"Failed to process message"` — **raw 없이는 처리하지 않음**이 정책.

**파일:** `storage_mongo.py` (`insert_raw`); `consumer.py` (메시지 단위 try/except).

---

## 5. 앵커 키 없음 (hard orphan)

**상황:** `passport`도 없고, `fullname`도 없고, `name`+`last_name`(성 > 3글자)도 없고, 유효한 `address` 앵커도 없음 (`has_identity` 거짓).

**흐름:**

1. `insert_raw` 성공 후: `update_processing(..., orphan, hard_orphan, no_anchor_key)`.
2. `logger.bind(..., type="orphan").warning(...)`.

**파일:** `consumer.py` (`if not has_identity` 블록).

**예:** `{"company":"ACME"}`만 있는 경우 — 신원 체인 불가.

---

## 6. 도메인 분류 (`infer_domain`)

**상황:** Pydantic 이전에 `raw_messages.domain`에 휴리스틱 라벨.

**흐름:** `infer_domain(payload)` — `company`, `fullname`, `address`, `ipv4`, `passport` 등 존재 여부.

**파일:** `consumer.py` → `infer_domain`.

**예시 표:**

| 요약 페이로드 | 전형적 `domain` |
|---------------|----------------|
| `fullname` + `company` | `professional` |
| `fullname` + `address`, `company` 없음 | `location` |
| `address` + `ipv4`, fullname/company 없음 | `net` |
| `passport` + 개인/은행 필드 | `personal` / `bank` |

---

## 7. Pydantic 검증 (`validate_classified_buckets`)

**상황:** 비어 있지 않은 버킷은 Redis/SQL 전에 `core.schemas`로 검증.

**흐름:**

1. `buckets = RedisAccumulator.classify_fragment(raw_content)` — `FIELD_DOMAIN_MAP` 및 `unmapped_data`.
2. `ok, err = validate_classified_buckets(buckets)`.
3. `not ok`면: `update_processing(..., failed, VALIDATION_ERROR, error_details=err)` 및 에러 로그.

**파일:** `redis_accumulator.py` (`classify_fragment`); `core/domain_buckets.py`; `consumer.py`.

**예:** `bank_data`에 `salary: "not_a_number"` → `ValidationError`가 `err`에 포함.

---

## 8. 신원 해석 및 Redis

**상황:** 검증 성공 후 **정규화된 passport**를 얻거나 큐에 남김.

**메인 흐름:** `resolved = self.accumulator.process_fragment(raw_content)` (`consumer.py`).

**`RedisAccumulator.process_fragment` 내부** (`redis_accumulator.py`):

1. `_canonicalize_fragment` — 호칭 제거, sex 정규화.
2. `IdentityResolver.register_identity_bridges` — Redis `fullname:{nf}→passport`, `address:{na}→fullname` (`redis_identity.py`).
3. 대기 재시도: `_retry_pending_by_name`, `_retry_pending_fragments`.
4. `passport = self.resolver.resolve_passport` — 순서: 직접 passport → Redis `fullname:` → `address:`→`fullname:`→passport.
5. passport 있으면: `_accumulate`, `update_domain_status`, `np` 반환.
6. 없으면: `_save_pending_by_name` 또는 `_save_pending_fragment`, `None` 반환.

**파일:** `redis_accumulator.py`, `redis_identity.py`, `core/utils.py`.

**예 A:** `{"passport":"X", ...}` → 즉시 누적.

**예 B:** fullname만 있고 Redis에 브리지 없음 → `pending:name:{nf}` 큐; Mongo raw는 **`pending`** (`_reconcile_stale_pending`이 TTL 후 orphan으로 승격, §14). `ambiguous_*` / `no_matching_record` orphan은 **수동 재처리**와 Postgres fallback에서 주로 설정(§16).

---

## 9. Redis 대기 큐 (fullname / address)

### 9.1. 이름 기준 대기

**함수:** `_save_pending_by_name` — Redis 리스트 `pending:name:{nf}`, TTL `TTL_SECONDS` (코드값; 운영에서는 원칙 문서의 30분과 정렬).

**조건:** `fullname`→`nf`는 있으나 아직 Redis에 passport 브리지 없음.

### 9.2. 주소 기준 대기 (net 스타일)

**함수:** `_save_pending_fragment` — 키 `pending:addr:{na}`.

**조건:** 전형적 fullname 없이 address만 있는 등, address→fullname→passport 체인이 생길 때까지 보관.

### 9.3. 다른 메시지 도착 시 비우기

**함수:** `_retry_pending_by_name`, `_retry_pending_fragments` — passport 또는 브리지 등장 시 큐 재처리.

---

## 10. PostgreSQL 마이크로 배치 적재

### 10.1. `process_fragment`가 passport 문자열을 반환할 때

**흐름:**

1. `full_state = self.accumulator.get_serialized_state(resolved)` — 도메인 JSON + `unmapped_data` + `is_complete`.
2. `fr = self.sql_storage.enqueue_save(full_state, mongo_id, ins.created_at)` — `MicroBatchWriter.enqueue`가 `BATCH_SIZE` 또는 `BATCH_MAX_AGE_SEC`로 묶음 (`sql_merge.py`).
3. `update_processing(mongo_id, pending)` 및 즉시 flush 시 `FlushResult`에 따른 `_apply_sql_flush_results`.

**파일:** `consumer.py`; `redis_accumulator.py` (`get_serialized_state`); `storage_sql.py`.

### 10.2. `process_fragment`가 `None`일 때

**흐름:** consumer가 여전히 Mongo를 **`pending`**으로 둠 — SQL `enqueue`는 직렬화 상태에 passport가 필요해 스킵됨(`storage_sql.py` 참고).

**파일:** `consumer.py` (`if resolved`의 `else`).

### 10.3. Flush 및 최종 상태

**함수:** `MicroBatchWriter._execute_batch` → `source_created_at` 순으로 `merge_one_item_into_state`; `Employee.objects.update_or_create`; 민감 이벤트 시 `DataConflict.objects.create`.

**결과:** `FlushResult.matched_mongo_ids` / `conflict_mongo_ids`; `_apply_sql_flush_results`가 Mongo를 `matched` 또는 `conflict`로 갱신.

**예:** 첫 은행 메시지에 새 IBAN → 충돌 없이 `matched`.

---

## 11. SQL 단계 민감 충돌 (IBAN / salary)

**상황:** Postgres에 이미 비어 있지 않은 IBAN/급여가 있는데 다른 값이 들어옴.

**흐름:** `sql_merge.merge_bank_domain`이 필드를 덮어쓰지 않고 conflict 목록에 추가; `_execute_batch`가 `DataConflict` 행과 `has_pending_conflicts` 처리.

**파일:** `sql_merge.py` (`merge_bank_domain`, `merge_one_item_into_state`); `storage_sql.py` (`_execute_batch`).

**예:** 기존 `ES12…` vs 신규 `ES99…` → `_apply_sql_flush_results` 후 raw는 `conflict`.

---

## 12. 인프라 오류 (Kafka, MongoDB, PostgreSQL)

### 12.1. Kafka: EOF가 아닌 오류

**흐름:** 로그 후 `continue` — JSON 파싱 전이면 해당 Mongo raw 없음.

**파일:** `consumer.py` (`msg.error()`).

### 12.2. PostgreSQL: 배치 재시도

**흐름:** `OperationalError`에 대해 `_execute_batch_with_retries` 최대 3회 백오프; 전부 실패 시 예외 상승.

**파일:** `storage_sql.py` (`MicroBatchWriter._execute_batch_with_retries`).

### 12.3. 직렬화 상태에 passport 없이 `enqueue`

**흐름:** `MicroBatchWriter.enqueue`가 `None` 반환 및 경고 로그 — UPSERT 없음.

**파일:** `storage_sql.py`.

---

## 13. 정상 종료 (`flush_all`)

**상황:** SIGINT / SIGTERM.

**흐름:** `BufferedRawIngestor.start()`의 `finally` → `_apply_sql_flush_results(self.storage, self.sql_storage.flush_all())` → `consumer.close()`.

**파일:** `consumer.py`; `storage_sql.py` (`flush_all`).

---

## 14. 조정: 오래된 `pending`

**상황:** `processing_status="pending"`이고 `created_at`이 루프 기준 cutoff 이전(약 5초마다, `PENDING_TTL_SECONDS`).

**흐름:** `consumer.py`의 `_reconcile_stale_pending`:

- 신원 단서가 있었으면(여권/이름/주소 등) → `soft_orphan` + `ttl_expired_without_passport` 등.
- 없으면 → `hard_orphan` + `no_anchor_key`.
- `MongoStorage.update_processing` + orphan 로그.

**파일:** `consumer.py` (`_reconcile_stale_pending`); `storage_mongo.py` (`find_reprocess_candidates`에 `processing_statuses=["pending"]`, `created_to=cutoff` 후 각 `_id`에 `update_processing`).

---

## 15. 조정: Mongo ↔ Postgres 크로스 스토어 복구

**상황:** Postgres `employees.source_ids`에 이미 `mongo_id`가 있는데 Mongo raw가 `pending`/`orphan`/`failed`이고 보류 중인 `DataConflict`도 없음.

**흐름:** `_reconcile_cross_store`가 Django 모델을 로드하고 `source_ids`를 순회하며 Mongo를 `matched`로 맞춤.

**파일:** `consumer.py` (`_reconcile_cross_store`); `storage_mongo.py` (`get_raw_by_id`, `update_processing`).

**예:** SQL 쓰기는 성공했으나 Mongo 상태 갱신만 실패한 뒤, 다음 주기에 정합.

---

## 16. 수동 재처리 (Django Admin)

**상황:** 운영자가 UI에서 `orphan` 또는 `failed` raw를 재처리.

**공통 흐름 (`OrphanReprocessingService._reprocess_docs`):**

1. `increment_retry_count(mongo_id)`.
2. `infer_domain` / `classify_fragment` / `validate_classified_buckets` — 온라인 파이프라인과 동일 규칙.
3. `process_fragment(payload)`; `None`이면 `_resolve_passport_from_processed_store`(Postgres에서 **fullname/address 1:1** fallback).
4. 주입한 passport로 다시 merge되면: `enqueue_save`, `pending`, `_apply_sql_flush_results`, 마지막 `flush_all`.
5. 여전히 없으면: `update_processing(..., orphan, soft_orphan, orphan_reason)` — `ambiguous_fullname_match`, `ambiguous_address_match`, `no_matching_record` 등.

**파일:** `backend/hr_system/reprocessing.py`; `consumer._apply_sql_flush_results`, `infer_domain`, `_normalized_bridge_fields` 재사용; `views.py` HTTP.

**하위 경우:**

| 경우 | Mongo 전형적 결과 |
|------|---------------------|
| 검증 실패 | `failed` + `VALIDATION_ERROR` |
| PG에서 fullname/address로 직원 1명 | `pending` → flush → `matched` / `conflict` |
| PG에서 0명 | `orphan` + `no_matching_record` |
| PG에서 2명 이상 | `orphan` + `ambiguous_*` |
| Redis만으로 이미 해석 | 온라인 파이프라인과 동일 |

**예:** `location`이 `no_matching_record`로 orphan → 나중에 해당 `normalized_fullname`이 유일한 직원으로 생김 → 재처리 시 PG에서 passport 찾아 병합.

---

## 17. Admin에서 충돌 해결 (`approve` / `ignore`)

**상황:** HR이 대기 중인 `DataConflict` 행을 처리.

**흐름:** `admin.py`의 `DataConflictAdmin.approve_selected` / `ignore_selected`: 상태·resolution·이력·`has_pending_conflicts`, 필요 시 `source_mongo_id`로 Mongo `conflict_resolved` 등(동일 파일 구현 참고).

**파일:** `backend/hr_system/admin.py`.

---

## 18. REST API 및 마스킹 (읽기 전용)

**상황:** HTTP 클라이언트가 직원/충돌 조회.

**흐름:** `viewsets.py` + `serializers.py` + `masking.py` — 마스킹된 응답, 파이프라인 raw는 수정하지 않음.

**파일:** `backend/hr_system/viewsets.py`, `serializers.py`, `masking.py`.

---

## 19. Prometheus 메트릭 및 Loguru 로그

**상황:** 운영 관측.

**메트릭:** `pipeline/main.py`가 스레드로 `processor.start_metrics_server` 기동; `consumer.py` / `reprocessing.py`에서 Counter 증가.

**로그:** `consumer.py`에서 Loguru sink를 `logs/pipeline.json`, `logs/orphans.json`(JSON 직렬화)로 구성.

---

## 20. 요약 매트릭스: 상황별 Mongo 최종 상태

| # | 상황 | `processing_status` / 비고 |
|---|------|------------------------------|
| 1 | Kafka 중복 | insert 이후 처리 스킵(상태 변경 없음) |
| 2 | 앵커 없음 | `orphan` / `hard_orphan` / `no_anchor_key` |
| 3 | Pydantic 검증 실패 | `failed` / `VALIDATION_ERROR` |
| 4 | passport 해석 + flush 성공(민감 충돌 없음) | 중간 `pending` 후 `matched` |
| 5 | IBAN/급여 충돌 flush | `conflict` |
| 6 | Redis만 대기(passport 없음) | TTL/재처리 전까지 `pending` |
| 7 | reconcile: pending TTL·신원 단서 있음 | `orphan` / `soft_orphan` / `ttl_expired_without_passport` |
| 8 | reconcile: pending TTL·신원 단서 없음 | `orphan` / `hard_orphan` / `no_anchor_key` |
| 9 | 크로스 스토어 복구 | `matched` |
|10 | 재처리: PG 모호 | `orphan` / `soft_orphan` / `ambiguous_*` |
|11 | 재처리: PG 무일치 | `orphan` / `no_matching_record` |
|12 | 메시지 `try` 일반 예외 | 에러 로그; 실패 시점에 따라 Mongo 불일치 가능 |

---

## 부록: 실시간 vs 재처리

- **실시간(consumer):** 멱등성·raw 우선; passport 없는 조각은 Redis+`pending`으로 오래 남을 수 있음.
- **재처리(Admin):** 동일 검증 + Redis 브리지가 없을 때 **Postgres 결정적 fallback**.

코드 변경 시 본 문서 §1 표와 해당 절을 함께 갱신할 것.

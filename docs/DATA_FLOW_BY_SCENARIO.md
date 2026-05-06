# Flujos de datos por situación (pipeline HR Insights)

> **Objetivo:** describir **todas las situaciones relevantes** del recorrido Kafka → MongoDB → validación → Redis → PostgreSQL → Admin, con **ejemplos** y referencias a **archivo + función** del código.
> **Autoridad normativa:** si hay conflicto con la política, prevalece [`DataProcessingPrinciples.md`](../DataProcessingPrinciples.md).

---

## Tabla de contenidos

1. [Mapa rápido de módulos](#1-mapa-rápido-de-módulos)
2. [Diagrama lógico global](#2-diagrama-lógico-global)
3. [Ciclo continuo del consumidor (sin mensaje / con mensaje)](#3-ciclo-continuo-del-consumidor)
4. [Persistencia raw e idempotencia Kafka](#4-persistencia-raw-e-idempotencia-kafka)
5. [Sin clave de ancla (hard orphan)](#5-sin-clave-de-ancla-hard-orphan)
6. [Clasificación de dominio (`infer_domain`)](#6-clasificación-de-dominio-infer_domain)
7. [Validación Pydantic (`validate_classified_buckets`)](#7-validación-pydantic-validate_classified_buckets)
8. [Resolución de identidad y Redis](#8-resolución-de-identidad-y-redis)
9. [Colas pendientes en Redis (fullname / address)](#9-colas-pendientes-en-redis-fullname--address)
10. [Encolado PostgreSQL y micro-batch](#10-encolado-postgresql-y-micro-batch)
11. [Conflictos sensibles (IBAN / salary) en SQL](#11-conflictos-sensibles-iban--salary-en-sql)
12. [Errores de infraestructura (Kafka, Mongo, PostgreSQL)](#12-errores-de-infraestructura-kafka-mongodb-postgresql)
13. [Apagado ordenado (`flush_all`)](#13-apagado-ordenado-flush_all)
14. [Reconciliación: `pending` antiguo](#14-reconciliación-pending-antiguo)
15. [Reconciliación: reparación cross-store Mongo ↔ Postgres](#15-reconciliación-reparación-cross-store-mongo--postgres)
16. [Reprocesamiento manual (Django Admin)](#16-reprocesamiento-manual-django-admin)
17. [Resolución de conflictos en Admin (`approve` / `ignore`)](#17-resolución-de-conflictos-en-admin-approve--ignore)
18. [API REST y enmascarado (solo lectura)](#18-api-rest-y-enmascarado-solo-lectura)
19. [Métricas Prometheus y logs Loguru](#19-métricas-prometheus-y-logs-loguru)
20. [Matriz resumida: estado Mongo final por situación](#20-matriz-resumida-estado-mongo-final-por-situación)

---

## 1. Mapa rápido de módulos

| Ruta | Rol principal | Funciones / clases clave |
|------|-----------------|---------------------------|
| `pipeline/main.py` | CLI: carga `.env`, métricas opcionales, arranca ingestor | `main()`, `_start_metrics_daemon()`, `_ensure_logs_dir()` |
| `pipeline/consumer.py` | Bucle Kafka, orquestación, reconciliaciones ligeras | `run_ingestor_forever()`, `BufferedRawIngestor.start()`, `infer_domain()`, `_normalized_bridge_fields()`, `_reconcile_stale_pending()`, `_reconcile_cross_store()`, `_apply_sql_flush_results()` |
| `pipeline/storage_mongo.py` | Raw + índices + estados + consultas reproceso | `MongoStorage.__init__()`, `_setup_indexes()`, `insert_raw()`, `update_processing()`, `get_processing_status()`, `get_raw_by_id()`, `find_reprocess_candidates()`, `count_reprocess_candidates()`, `increment_retry_count()` |
| `pipeline/redis_accumulator.py` | Clasificación a buckets, merge Redis, pendientes | `RedisAccumulator.classify_fragment()`, `_canonicalize_fragment()`, `process_fragment()`, `get_serialized_state()`, `_accumulate()`, `_save_pending_*`, `_retry_pending_*` |
| `pipeline/redis_identity.py` | Puentes exactos fullname→passport, address→fullname | `IdentityResolver.register_identity_bridges()`, `resolve_passport()`, `deep_merge()`, `update_domain_status()`, `get_domain_status()`, `is_complete()` |
| `core/domain_buckets.py` | Validación Pydantic por dominio | `validate_classified_buckets()` |
| `core/schemas.py` | Modelos `PersonalData`, `LocationData`, … | constructores Pydantic invocados desde `validate_classified_buckets` |
| `core/utils.py` | Normalización y masking | `normalize_passport`, `normalize_fullname`, `normalize_address`, `mask_*`, `strip_leading_honorific_prefixes`, … |
| `pipeline/storage_sql.py` | Micro-batch hacia Postgres (Django ORM) | `SQLStorage.enqueue_save()`, `tick_flush()`, `flush_all()`, `MicroBatchWriter.enqueue()`, `_execute_batch()`, `_configure_django()` |
| `pipeline/sql_merge.py` | Merge puro + reglas sensibles | `merge_one_item_into_state()`, `merge_bank_domain()`, `derive_display_fields()`, constantes `BATCH_SIZE`, `BATCH_MAX_AGE_SEC` |
| `backend/hr_system/reprocessing.py` | Reproceso desde Mongo (orphan/failed) | `OrphanReprocessingService.list_orphans()`, `count_orphans()`, `reprocess_selected()`, `reprocess_filtered()`, `_reprocess_docs()`, `_resolve_passport_from_processed_store()` |
| `backend/hr_system/views.py` | HTTP para UI de huérfanos | `reprocess_orphans_selected()`, `reprocess_orphans_filtered()`, … |
| `backend/hr_system/admin.py` | Acciones Admin (conflictos, reproceso UI) | `DataConflictAdmin.approve_selected()`, `ignore_selected()`, … |
| `pipeline/processor.py` | Servidor HTTP `/metrics` (Prometheus) | `start_metrics_server()`, contadores |

---

## 2. Diagrama lógico global

```mermaid
flowchart TD
  K[Kafka mensaje] --> C[consumer.BufferedRawIngestor.start]
  C --> M[MongoStorage.insert_raw raw]
  M -->|duplicado| SKIP[Skip procesamiento]
  M -->|nuevo| ANCH{¿Ancla identity?}
  ANCH -->|no| HO[hard_orphan no_anchor_key]
  ANCH -->|sí| VAL[validate_classified_buckets]
  VAL -->|fail| F[failed VALIDATION_ERROR]
  VAL -->|ok| ACC[RedisAccumulator.process_fragment]
  ACC -->|passport resuelto| SER[get_serialized_state]
  ACC -->|sin passport| PEND[pending Redis colas]
  SER --> Q[SQLStorage.enqueue_save]
  Q --> FL[tick_flush / flush batch]
  FL --> PG[(PostgreSQL employees)]
  FL --> MUP[Mongo update matched/conflict]
```

---

## 3. Ciclo continuo del consumidor

### 3.1. Cada iteración del `while` (con o sin mensaje)

**Archivo:** `pipeline/consumer.py`  
**Función:** `BufferedRawIngestor.start()`

1. Cada ~5 s (`_last_pending_reconcile_at`): `_reconcile_stale_pending(self.storage, stale_seconds=self.pending_ttl_seconds)` → ver §14.
2. Cada `RECONCILE_INTERVAL_SECONDS` (p. ej. 1 h): `_reconcile_cross_store(self.storage)` → ver §15.
3. `msg = self.consumer.poll(timeout=1.0)` (`confluent_kafka.Consumer`).
4. Si `msg is None`: `self.sql_storage.tick_flush()` y `_apply_sql_flush_results(...)` → micro-batch por antigüedad (§10).
5. Si `msg.error()` y no es `_PARTITION_EOF`: se registra error y se continúa.
6. Si hay payload JSON válido: flujo §4 en adelante.

**Ejemplo:** con cola Kafka vacía, el proceso sigue llamando a `tick_flush()` y las reconciliaciones; Postgres puede recibir lotes aunque no entren mensajes nuevos.

---

## 4. Persistencia raw e idempotencia Kafka

### 4.1. Primera vez: insert OK

**Situación:** llega un JSON nuevo con coordenadas Kafka `(topic, partition, offset)` no vistas.

**Flujo:**

1. `json.loads(msg.value().decode("utf-8"))` → `raw_content`.
2. `infer_domain(raw_content)` → etiqueta heurística `domain` (no sustituye Pydantic).
3. `_normalized_bridge_fields(raw_content)` → `np, nf, na` para índices Mongo.
4. `MongoStorage.insert_raw(...)` → documento con `processing_status: "raw"` y campos normalizados.

**Archivos:** `consumer.py` (`infer_domain`, `_normalized_bridge_fields`, `insert_raw`); `storage_mongo.py` (`insert_raw`).

**Ejemplo payload:** `{"passport":"AB1234567","name":"Ana","last_name":"García","email":"a@g.com"}` → `domain` heurístico típico `personal`.

### 4.2. Duplicado at-least-once (mismo offset)

**Situación:** Kafka reentrega el mismo `(topic, partition, offset)`.

**Flujo:**

1. `insert_raw` intenta `insert_one`; `DuplicateKeyError` → retorna `RawInsertResult(duplicate_kafka=True)`.
2. En `consumer`: `if ins.duplicate_kafka: MESSAGES_PROCESSED.inc(); continue` — **no** validación, **no** Redis, **no** SQL.

**Archivos:** `storage_mongo.py` (`insert_raw` índice único `uq_kafka_coordinate`); `consumer.py`.

**Ejemplo:** productor sin deduplicar y `enable.auto.commit` hace que el consumer reprocese; el sistema permanece idempotente.

### 4.3. Fallo grave al insertar raw

**Situación:** Mongo caído, red, permisos, etc.

**Flujo:** `insert_raw` relanza la excepción tras `logger.error`; el `except Exception` del bucle registra `"Failed to process message"` — el mensaje **no** queda garantizado en Mongo (política: no procesar sin raw).

**Archivos:** `storage_mongo.py` (`insert_raw`); `consumer.py` (try/except del mensaje).

---

## 5. Sin clave de ancla (hard orphan)

**Situación:** el payload no tiene `passport`, ni `fullname`, ni par `name`+`last_name` con apellido > 3 caracteres, ni `address` como ancla útil (`has_identity` falso).

**Flujo:**

1. Tras `insert_raw` OK: `MongoStorage.update_processing(..., processing_status="orphan", orphan_type="hard_orphan", orphan_reason="no_anchor_key")`.
2. Log orphan vía `logger.bind(..., type="orphan").warning(...)`.

**Archivos:** `consumer.py` (bloque `if not has_identity`).

**Ejemplo:** `{"company":"ACME"}` sin persona ni dirección → no hay cadena de identidad posible.

---

## 6. Clasificación de dominio (`infer_domain`)

**Situación:** heurística para etiquetar `raw_messages.domain` antes de Pydantic.

**Flujo:** reglas en `infer_domain(payload)` (presencia de `company`, `fullname`, `address`, `ipv4`, `passport`, etc.).

**Archivo:** `consumer.py` → `infer_domain`.

**Ejemplos:**

| Payload resumido | `domain` típico |
|------------------|-----------------|
| `fullname` + `company` | `professional` |
| `fullname` + `address`, sin `company` | `location` |
| `address` + `ipv4`, sin `fullname`/`company` | `net` |
| `passport` + datos personales / banco | `personal` / `bank` |

---

## 7. Validación Pydantic (`validate_classified_buckets`)

**Situación:** buckets no vacíos deben validarse con `core.schemas` antes de Redis/SQL.

**Flujo:**

1. `buckets = RedisAccumulator.classify_fragment(raw_content)` — agrupa campos por `FIELD_DOMAIN_MAP` y `unmapped_data`.
2. `ok, err = validate_classified_buckets(buckets)`.
3. Si `not ok`: `update_processing(..., failed, error_code="VALIDATION_ERROR", error_details=err)` y log `pipeline_event` con error.

**Archivos:** `redis_accumulator.py` (`classify_fragment`); `core/domain_buckets.py` (`validate_classified_buckets`); `consumer.py`.

**Ejemplo:** `salary: "no_es_numero"` en `bank_data` → fallo `ValidationError` encapsulado en `err`.

---

## 8. Resolución de identidad y Redis

**Situación:** validación OK; hay que obtener **passport normalizado** o dejar el fragmento en cola.

**Flujo principal:** `resolved = self.accumulator.process_fragment(raw_content)` (`consumer.py`).

**Dentro de** `RedisAccumulator.process_fragment` (`redis_accumulator.py`):

1. `_canonicalize_fragment` — honoríficos en nombre, sexo canónico.
2. `IdentityResolver.register_identity_bridges(canonical_fragment)` — Redis `fullname:{nf}→passport`, `address:{na}→fullname` (`redis_identity.py`).
3. Reintentos de pendientes: `_retry_pending_by_name`, `_retry_pending_fragments` si aplica.
4. `passport = self.resolver.resolve_passport(canonical_fragment)` — orden: passport directo → Redis `fullname:` → cadena `address:`→`fullname:`→passport.
5. Si hay `passport`: `_accumulate` — merge en `passport:{np}:domains` y `update_domain_status`; retorna `np`.
6. Si **no** hay `passport`: `_save_pending_by_name` o `_save_pending_fragment`; retorna `None`.

**Archivos:** `redis_accumulator.py`, `redis_identity.py`, `core/utils.py` (normalización).

**Ejemplo A (passport en mensaje):** `{"passport":"X", ...}` → `resolve_passport` devuelve `X` → acumulación inmediata.

**Ejemplo B (solo fullname, sin empleado previo en Redis):** `resolve_passport` devuelve `None` → cola `pending:name:{nf}`; el consumer marca el raw en Mongo como **`pending`** (el ascenso a `orphan` por TTL lo hace `_reconcile_stale_pending`, §14). Los huérfanos con `ambiguous_*` / `no_matching_record` aparecen sobre todo tras **reproceso manual** cuando el fallback Postgres no desambigua (§16).

---

## 9. Colas pendientes en Redis (fullname / address)

### 9.1. Pendiente por nombre

**Función:** `_save_pending_by_name` — lista Redis `pending:name:{nf}` con TTL (`TTL_SECONDS` en código; alinear con principios de 30 min en despliegue productivo).

**Disparador:** fragmento con `fullname` resoluble a `nf` pero sin passport en Redis aún.

### 9.2. Pendiente por dirección (estilo net)

**Función:** `_save_pending_fragment` — clave `pending:addr:{na}`.

**Disparador:** fragmento sin `fullname` típico (p. ej. net) guardado hasta exista cadena address→fullname→passport.

### 9.3. Drenaje al llegar otro mensaje

**Funciones:** `_retry_pending_by_name`, `_retry_pending_fragments` — reprocesan JSON en cola cuando aparece passport o puente.

---

## 10. Encolado PostgreSQL y micro-batch

### 10.1. Cuando `process_fragment` devuelve passport

**Flujo:**

1. `full_state = self.accumulator.get_serialized_state(resolved)` — JSON por dominios + `unmapped_data` + `is_complete`.
2. `fr = self.sql_storage.enqueue_save(full_state, mongo_id, ins.created_at)` — `MicroBatchWriter.enqueue` agrupa por `BATCH_SIZE` o `BATCH_MAX_AGE_SEC` (`sql_merge.py`).
3. `update_processing(mongo_id, pending)` y `_apply_sql_flush_results` si el flush inmediato devolvió `FlushResult`.

**Archivos:** `consumer.py`; `redis_accumulator.py` (`get_serialized_state`); `storage_sql.py`.

### 10.2. Cuando `process_fragment` devuelve `None`

**Flujo:** el consumer **también** pone `processing_status="pending"` (fragmento aún no enlazado a passport para SQL — Postgres exige passport en `enqueue`).

**Archivo:** `consumer.py` (rama `else` tras `if resolved`).

### 10.3. Flush y estados finales

**Funciones:** `MicroBatchWriter._execute_batch` → `merge_one_item_into_state` por ítem ordenado por `source_created_at` (recencia Mongo); `Employee.objects.update_or_create`; `DataConflict.objects.create` si hay eventos sensibles.

**Resultado:** `FlushResult.matched_mongo_ids` / `conflict_mongo_ids`; `_apply_sql_flush_results` en `consumer.py` pone Mongo `matched` o `conflict` según corresponda.

**Ejemplo:** primer mensaje banco con IBAN nuevo → merge sin conflicto → `matched`.

---

## 11. Conflictos sensibles (IBAN / salary) en SQL

**Situación:** Postgres ya tiene IBAN/salario no nulo y llega otro valor distinto.

**Flujo:** `merge_bank_domain` en `sql_merge.py` añade entradas a `conflicts` sin sobrescribir el campo; `_execute_batch` crea filas `DataConflict` pendientes y `has_pending_conflicts`.

**Archivos:** `sql_merge.py` (`merge_bank_domain`, `merge_one_item_into_state`); `storage_sql.py` (`_execute_batch`).

**Ejemplo:** IBAN `ES12…` existente vs nuevo `ES99…` → `processing_status` del raw en `conflict` tras `_apply_sql_flush_results`.

---

## 12. Errores de infraestructura (Kafka, MongoDB, PostgreSQL)

### 12.1. Kafka: error distinto de EOF

**Flujo:** log y `continue` — no se toca Mongo del mensaje corrupto (no hay parse OK).

**Archivo:** `consumer.py` (`msg.error()`).

### 12.2. PostgreSQL: reintentos de batch

**Flujo:** `_execute_batch_with_retries` hasta 3 veces con backoff en `OperationalError`; si falla todo, excepción hacia arriba (el consumer puede registrar error genérico en el `except` del mensaje si ocurre durante el procesamiento del mismo tick).

**Archivo:** `storage_sql.py` (`MicroBatchWriter._execute_batch_with_retries`).

### 12.3. `enqueue` sin passport en estado serializado

**Flujo:** `MicroBatchWriter.enqueue` retorna `None` y log de advertencia — no UPSERT.

**Archivo:** `storage_sql.py`.

---

## 13. Apagado ordenado (`flush_all`)

**Situación:** SIGINT / SIGTERM.

**Flujo:** `finally` en `BufferedRawIngestor.start()` → `_apply_sql_flush_results(self.storage, self.sql_storage.flush_all())` → `consumer.close()`.

**Archivos:** `consumer.py`; `storage_sql.py` (`flush_all`).

---

## 14. Reconciliación: `pending` antiguo

**Situación:** documentos `processing_status="pending"` con `created_at` anterior al cutoff del bucle (~cada 5 s con `PENDING_TTL_SECONDS`).

**Flujo:** `_reconcile_stale_pending` en `consumer.py`:

- Si el documento tenía señales de identidad (passport/fullname/address…) → `soft_orphan` + `ttl_expired_without_passport` (o razonamiento análogo según campos).
- Si no → `hard_orphan` + `no_anchor_key`.
- `MongoStorage.update_processing` + log orphan.

**Archivos:** `consumer.py` (`_reconcile_stale_pending`); `storage_mongo.py` (`find_reprocess_candidates` con `processing_statuses=["pending"]` y `created_to=cutoff`, luego `update_processing` por cada `_id`).

---

## 15. Reconciliación: reparación cross-store Mongo ↔ Postgres

**Situación:** Postgres ya incluye `mongo_id` en `employees.source_ids` pero Mongo sigue `pending`/`orphan`/`failed` sin conflicto pendiente.

**Flujo:** `_reconcile_cross_store` importa modelos Django, recorre empleados con `source_ids`, y si no hay `DataConflict` pendiente, marca `matched` en Mongo.

**Archivos:** `consumer.py` (`_reconcile_cross_store`); `storage_mongo.py` (`get_raw_by_id`, `update_processing`).

**Ejemplo:** escritura SQL OK pero falló el update Mongo del raw; la hora siguiente se alinea.

---

## 16. Reprocesamiento manual (Django Admin)

**Situación:** operador reprocesa `orphan` o `failed` desde la UI.

**Flujo común (`OrphanReprocessingService._reprocess_docs`):**

1. `increment_retry_count(mongo_id)`.
2. `infer_domain` / `classify_fragment` / `validate_classified_buckets` — mismas reglas que el pipeline online.
3. `process_fragment(payload)`; si `None`, `_resolve_passport_from_processed_store` (Postgres **fallback** 1:1 por `normalized_fullname` o `normalized_address`).
4. Si con passport inyectado vuelve a haber merge: `enqueue_save`, `pending`, `_apply_sql_flush_results`, `flush_all` final.
5. Si sigue sin passport: `update_processing(..., orphan, soft_orphan, orphan_reason)` con `ambiguous_fullname_match`, `ambiguous_address_match`, `no_matching_record`, etc.

**Archivos:** `backend/hr_system/reprocessing.py`; reutiliza `consumer._apply_sql_flush_results`, `infer_domain`, `_normalized_bridge_fields`; `redis_accumulator`, `storage_mongo`, `storage_sql`; `views.py` para HTTP.

**Sub-situaciones:**

| Caso | Resultado típico Mongo |
|------|-------------------------|
| Validación fallida | `failed` + `VALIDATION_ERROR` |
| PG encuentra 1 empleado por fullname/address | `pending` → flush → `matched` / `conflict` |
| PG encuentra 0 | `orphan` `no_matching_record` |
| PG encuentra >1 | `orphan` `ambiguous_*` |
| `process_fragment` ya resolvió sin PG | igual que pipeline online |

**Ejemplo:** huérfano `location` por `no_matching_record`; más tarde se crea empleado con ese `normalized_fullname` único; reproceso encuentra passport en PG y fusiona.

---

## 17. Resolución de conflictos en Admin (`approve` / `ignore`)

**Situación:** HR resuelve filas `DataConflict` pendientes.

**Flujo:** `DataConflictAdmin.approve_selected` / `ignore_selected` (`admin.py`): actualizan estado/resolución, historial, bandera `has_pending_conflicts`, y opcionalmente sincronizan Mongo `conflict_resolved` vía `source_mongo_id` (ver implementación en el mismo archivo).

**Archivos:** `backend/hr_system/admin.py`.

---

## 18. API REST y enmascarado (solo lectura)

**Situación:** cliente HTTP consulta empleados o conflictos.

**Flujo:** `viewsets.py` + `serializers.py` + `masking.py` — datos enmascarados, sin reescribir pipeline.

**Archivos:** `backend/hr_system/viewsets.py`, `serializers.py`, `masking.py`.

---

## 19. Métricas Prometheus y logs Loguru

**Situación:** observabilidad operativa.

**Flujo métricas:** `pipeline/main.py` arranca hilo con `start_metrics_server` (`processor.py`); contadores incrementados en `consumer.py` / `reprocessing.py`.

**Flujo logs:** `logger` en `consumer.py` (configuración de sinks JSON a `logs/pipeline.json` y `logs/orphans.json`).

---

## 20. Matriz resumida: estado Mongo final por situación

| # | Situación | `processing_status` / notas |
|---|-----------|-----------------------------|
| 1 | Duplicado Kafka | Sin cambio tras insert (se ignora procesamiento) |
| 2 | Sin ancla | `orphan` / `hard_orphan` / `no_anchor_key` |
| 3 | Validación Pydantic | `failed` / `VALIDATION_ERROR` |
| 4 | Resuelto passport + flush OK sin conflicto sens. | `matched` (tras `pending` intermedio) |
| 5 | Flush con conflicto IBAN/salario | `conflict` |
| 6 | Solo Redis pendiente (sin passport) | `pending` hasta TTL/reproceso |
| 7 | TTL pending sin passport en reconcile | `orphan` / `soft_orphan` / `ttl_expired_without_passport` |
| 8 | TTL pending sin identidad | `orphan` / `hard_orphan` / `no_anchor_key` |
| 9 | Cross-store repair | `matched` |
|10 | Reproceso: ambigüedad PG | `orphan` / `soft_orphan` / `ambiguous_*` |
|11 | Reproceso: sin match PG | `orphan` / `no_matching_record` |
|12 | Error genérico en `try` mensaje | Log error; estado Mongo puede quedar inconsistente según punto de fallo |

---

## Apéndice: coherencia con reproceso y tiempo real

- **Tiempo real (consumer):** prioriza idempotencia y “raw primero”; muchos fragmentos sin passport quedan en `pending`+Redis hasta puente o TTL.
- **Reproceso (Admin):** misma validación; añade **fallback determinista** en Postgres cuando Redis ya no tiene el puente.

Para ampliar este documento cuando cambie el código, actualizar las secciones afectadas y la tabla del §1.

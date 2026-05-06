# Mapa detallado del árbol del proyecto

Este documento explica la estructura del repositorio y la responsabilidad de cada carpeta/archivo clave.
Se usa para onboarding técnico, handover y revisiones de arquitectura.

---

## 1. Vista general del repositorio

```text
.
├── DataProcessingPrinciples.md
├── README.md
├── docs/
├── backend/
├── core/
├── pipeline/
├── tests/
├── scripts/
├── monitoring/
├── logs/
├── docker-compose.yml
├── pyproject.toml
└── main.py
```

---

## 2. Archivos raíz (root)

### `DataProcessingPrinciples.md`

- Constitución técnica del proyecto.
- Define reglas obligatorias de identidad, validación, privacidad, estados, retry y reconciliación.
- Si una implementación contradice este documento, la implementación se considera incorrecta.

### `README.md`

- Runbook operativo para evaluadores:
  - prerequisites,
  - arranque de infraestructura,
  - variables `.env`,
  - ejecución de Django/pipeline,
  - troubleshooting.
- Punto de entrada principal para quien ejecuta el proyecto por primera vez.

### `docker-compose.yml`

- Entorno local de infraestructura **sin Kafka**: MongoDB, PostgreSQL, Redis, servicio **pipeline** (`Dockerfile.pipeline`), Prometheus (9090), Grafana (3000).
- El servicio **pipeline** incluye `env_file: .env` (raíz del repo) y solo sobrescribe `POSTGRES_HOST`, `MONGO_HOST` y `REDIS_HOST` para la red Docker; el resto (credenciales, `KAFKA_BOOTSTRAP_SERVERS`, etc.) sale del mismo `.env` que usarías en el host.
- Kafka sigue siendo **externo**; desde el contenedor hacia un broker en el host suele hacer falta `KAFKA_BOOTSTRAP_SERVERS=host.docker.internal:29092` en `.env`.
- **`docker-compose.kafka.example.yml`**: proyecto Compose **opcional e independiente** que solo levanta Zookeeper + Kafka en el host **29092**, por si no tienes ya un broker externo.

Credenciales por defecto del Compose principal deben reflejarse en el `.env` de la raíz (`POSTGRES_*`, `MONGO_*`, `MONGO_AUTH_SOURCE=admin` para usuario root de Mongo).

### `pyproject.toml`

- Dependencias Python y tooling (`uv`, `pytest`, settings de test).
- Configuración de calidad/ejecución de pruebas.

### `main.py`

- Entry-point alternativo del proyecto (si aplica según implementación local).
- La ruta principal del pipeline suele ser `python -m pipeline.main`.

---

## 3. Carpeta `docs/`

Documentación funcional/arquitectónica para operación, handover y presentación.

### `docs/ARQUITECTURA_SOLUCION.md`

- Describe el *cómo* y el *por qué* de las decisiones de arquitectura.
- Traducible a material de presentación para stakeholders.

### `docs/DEVELOPER_HANDOVER.md`

- Guía en inglés para mantenedores:
  - mapa de módulos,
  - flujos de runtime,
  - puntos de extensión,
  - checklist operativo.

### `docs/PRESENTACION_PROYECTO_ES.md`

- Guion de presentación (slides, bullets y notas de speaker).
- Recomendado para demo técnica y defensa de decisiones de diseño.

### `docs/DATA_FLOW_BY_SCENARIO.md`

- Catálogo de **situaciones** del pipeline (idempotencia, validación, Redis, SQL, reconciliación, reproceso, Admin).
- Incluye **ejemplos** y tabla de **archivo → función** para mantenimiento y onboarding técnico.

### `docs/PROYECTO_TREE_MAP.md` (este archivo)

- Mapa detallado de estructura y responsabilidad por archivo/carpeta.

---

## 4. Carpeta `backend/` (Django)

Contiene la aplicación web/administrativa y la capa API.

```text
backend/
├── config/
│   ├── settings.py
│   ├── settings_test.py
│   └── urls.py
└── hr_system/
    ├── admin.py
    ├── models.py
    ├── forms.py
    ├── views.py
    ├── urls.py
    ├── reprocessing.py
    ├── templates/
    ├── migrations/
    └── ...
```

### `backend/config/settings.py`

- Configuración principal Django.
- Incluye integración de tema Admin (`django-unfold`) y navegación lateral.
- Carga variables de entorno para DB y seguridad.

### `backend/config/settings_test.py`

- Configuración para tests (normalmente SQLite/mocks).
- Aísla pruebas de infraestructura real.

### `backend/hr_system/models.py`

- Modelos principales:
  - `Employee` (store procesado),
  - `DataConflict` (conflictos sensibles).
- Define shape y relaciones de tablas en PostgreSQL.

### `backend/hr_system/admin.py`

- Admin de Django para operación:
  - vista de `Employee`,
  - vista de `DataConflict`,
  - página de `Orphan reprocessing`,
  - acciones de resolución (`approve`/`ignore`) en conflictos.

### `backend/hr_system/reprocessing.py`

- Servicio de reprocesamiento manual desde Mongo.
- Aplica reglas vigentes de normalización/validación/identity chain.
- Incluye guardas operativas (filtros, rango de fechas, lotes).

### `backend/hr_system/views.py` y `backend/hr_system/urls.py`

- Vistas de dashboard y acciones web auxiliares.
- Endpoints de interacción para panel operativo (cuando se habilitan fuera de Admin).

### `backend/hr_system/forms.py`

- Validaciones de formularios Django.
- Alineadas con reglas de schema/seguridad para no romper la lógica del pipeline.

### `backend/hr_system/templates/`

- Plantillas HTML para panel y Admin extendido.
- Incluye UI de orphan reprocessing con filtros, paginación y ordenación.

### `backend/hr_system/migrations/`

- Historial de cambios de esquema de la app Django.
- Debe mantenerse consistente con modelos y principios.

---

## 5. Carpeta `core/` (lógica compartida)

Núcleo reusable por pipeline y backend.

```text
core/
├── database.py
├── schemas.py
├── utils.py
├── domain_buckets.py
└── ...
```

### `core/database.py`

- Clientes DB compartidos (Mongo, Postgres, Redis).
- Reintentos automáticos para errores recuperables.

### `core/schemas.py`

- Modelos Pydantic de dominios.
- Validación formal previa a persistencia SQL.
- Soporte de política `extra="allow"` para no perder campos desconocidos.

### `core/utils.py`

- Normalización de identidad (`passport`, `fullname`, `address`).
- Canonicalización de valores (ej. códigos de `sex`).
- Enmascarado centralizado de PII para logs/API.

### `core/domain_buckets.py`

- Clasificación y validación unificada de buckets por dominio.
- Evita divergencia entre validación de pipeline y validación en Admin.

---

## 6. Carpeta `pipeline/` (ingestión y procesamiento)

Es la implementación del consumidor Kafka y su flujo de persistencia.

```text
pipeline/
├── main.py
├── consumer.py
├── processor.py
├── redis_accumulator.py
├── redis_identity.py
├── storage_mongo.py
├── storage_sql.py
└── sql_merge.py
```

### `pipeline/main.py`

- Entry-point del pipeline en runtime.
- Arranque de consumer + servidor de métricas (según flags/config).

### `pipeline/consumer.py`

- Loop principal:
  - consume Kafka,
  - inserta raw en Mongo,
  - valida,
  - resuelve identidad,
  - encola escritura SQL.
- También ejecuta reconciliación:
  - pending stale -> orphan,
  - reparación cross-store.

### `pipeline/redis_accumulator.py`

- Ensamblaje temporal de fragmentos en Redis.
- Canonicalización pre-merge para estado procesado.
- Gestión de pendientes por claves puente.

### `pipeline/redis_identity.py`

- Bridges de identidad en Redis (`fullname -> passport`, `address -> fullname`).
- Lookup rápido en flujo caliente.

### `pipeline/storage_mongo.py`

- Persistencia raw y estados de procesamiento.
- Gestión de índices obligatorios.
- Consultas para reprocessing/listados/contadores con filtros.

### `pipeline/storage_sql.py`

- Escritura procesada en PostgreSQL via micro-batch.
- Manejo de conflictos sensibles y merge por `passport`.

### `pipeline/sql_merge.py`

- Reglas puras de merge:
  - dedupe `source_ids`,
  - recency,
  - merge de dominios,
  - tratamiento de campos sensibles.

### `pipeline/processor.py`

- Contadores Prometheus y `start_metrics_server()` (`/metrics`); el bucle de negocio vive en `consumer.py`.

---

## 7. Carpeta `tests/`

Pruebas unitarias e integradas ligeras de reglas críticas.

Casos cubiertos típicamente:

- idempotencia Kafka,
- validación y normalización,
- honoríficos en fullname,
- reprocessing manual,
- reconciliación stale/cross-store,
- flujo de conflictos en Admin.

Archivos relevantes (ejemplos):

- `tests/test_schemas.py`
- `tests/test_accumulator.py`
- `tests/test_employee_admin.py`
- `tests/test_orphan_reprocess.py`
- `tests/test_consumer_reconcile.py`
- `tests/test_observability.py` (nombres de métricas, URI Mongo)

---

## 8. Carpeta `scripts/`

### `scripts/check_infra.py`

- Smoke check de infraestructura y precondiciones operativas.
- Verifica conectividad y recursos mínimos:
  - tablas requeridas,
  - índices Mongo obligatorios,
  - Redis,
  - broker Kafka TCP,
  - carpeta `logs/`,
  - (opcional) HTTP a `/metrics` del pipeline, `/-/ready` de Prometheus y `/api/health` de Grafana — desactivable con `SKIP_OBSERVABILITY_CHECKS=1`.

---

## 9. Carpeta `monitoring/`

### `monitoring/prometheus.yml`

- Jobs de scrape: Prometheus propio y el exportador del pipeline (`/metrics`). Hay **dos targets** (`pipeline:<puerto>` y `host.docker.internal:<puerto>`) para que funcione el pipeline **en Docker** o **en el host**; uno suele estar DOWN de forma esperada.

### `monitoring/README.md`

- Enlaces directos a **Targets** y **Query** de Prometheus, queries PromQL de ejemplo y notas sobre Grafana.

### `monitoring/grafana/provisioning/`

- **datasources**: Prometheus por defecto (`uid: hr-prometheus`, URL `http://prometheus:9090` en red Compose).
- **dashboards**: proveedor de tipo `file` apuntando a `/var/lib/grafana/dashboards` (montaje desde `monitoring/grafana/dashboards/`).

### `monitoring/grafana/dashboards/`

- Dashboards versionados (JSON), p. ej. `hr-pipeline-overview.json`, con paneles solo sobre contadores agregados (sin PII en etiquetas).

---

## 10. Carpeta `logs/`

- `logs/pipeline.json`: eventos generales de procesamiento.
- `logs/orphans.json`: eventos de orphan/reconciliación.
- Importante:
  - son auditoría operativa,
  - no son fuente de reprocessing.

---

## 11. Relación entre módulos (resumen rápido)

```mermaid
flowchart LR
    kafka[Kafka] --> consumer[pipeline/consumer.py]
    consumer --> mongo[pipeline/storage_mongo.py]
    consumer --> buckets[core/domain_buckets.py]
    buckets --> schemas[core/schemas.py]
    consumer --> redisAcc[pipeline/redis_accumulator.py]
    redisAcc --> redisId[pipeline/redis_identity.py]
    consumer --> sqlStore[pipeline/storage_sql.py]
    sqlStore --> sqlMerge[pipeline/sql_merge.py]
    sqlStore --> djangoModels[backend/hr_system/models.py]
    djangoAdmin[backend/hr_system/admin.py] --> reproc[backend/hr_system/reprocessing.py]
    reproc --> mongo
    reproc --> sqlStore
    check[scripts/check_infra.py] --> coredb[core/database.py]
```

---

## 12. Recomendación de lectura para onboarding

Orden sugerido para entender el proyecto en menos tiempo:

1. `DataProcessingPrinciples.md` (reglas no negociables)
2. `README.md` (ejecución local)
3. `pipeline/consumer.py` (flujo principal)
4. `pipeline/storage_mongo.py` y `pipeline/storage_sql.py` (persistencia)
5. `core/schemas.py` y `core/utils.py` (validación y normalización)
6. `backend/hr_system/admin.py` + `backend/hr_system/reprocessing.py` (operación manual)
7. `tests/` (comportamiento esperado)

---

## 13. Mantenimiento de este documento

- Actualizar este mapa cuando:
  - se añadan nuevas carpetas funcionales,
  - cambien responsabilidades de módulos existentes,
  - se agreguen documentos operativos/presentación en `docs/`.
- Si hay conflicto entre este mapa y `DataProcessingPrinciples.md`, prevalece `DataProcessingPrinciples.md`.

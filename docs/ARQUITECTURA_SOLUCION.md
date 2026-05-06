# HR Insights — Arquitectura de solución y decisiones de diseño

> **Objetivo**: Este documento describe **cómo se implementan** en este repositorio las **reglas de negocio y de integridad de datos** definidas en [`DataProcessingPrinciples.md`](../DataProcessingPrinciples.md) (en adelante, **documento de principios**) y **por qué** se tomaron dichas decisiones.
> **Audiencia**: revisiones de arquitectura, onboarding.
> **Relación**: si el documento de principios es la **constitución**, este documento es la **jurisprudencia/implementación/manual operativo**. En caso de conflicto, **prevalece el documento de principios**.

---

## 1. Problema y objetivos de calidad

### 1.1 Problema de negocio

* Datos de RRHH fragmentados (personal, localización, profesional, bancario, red) llegan en tiempo real desde múltiples fuentes (Kafka).
* Hay que **fusionar con seguridad** los fragmentos de una misma persona en **un único perfil**.
* Es **inaceptable** asociar datos sensibles a la persona equivocada.
* RRHH debe poder **ver y corregir datos reales**; logs y API requieren **enmascarado de PII**.

### 1.2 Objetivos de calidad (prioridad)

1. **Integridad de datos** > completitud
2. **Matching correcto** > matching heurístico (sin fuzzy)
3. **Validación antes de SQL**
4. **Reprocesamiento y tolerancia a duplicados** (Kafka at-least-once)

---

## 2. Arquitectura lógica end-to-end

Flujo:
Producer → Kafka → Consumer (pipeline)
→ MongoDB raw_messages
→ Clasificación/normalización/validación (Pydantic)
→ Redis (ensamblaje temporal)
→ PostgreSQL (perfil unificado)
→ Django Admin / API

**Decisión**:

* MongoDB = fuente de verdad para datos raw
* PostgreSQL = fuente de verdad para perfiles finales
* Redis = estado temporal

---

## 3. Kafka y capa de ingestión

### 3.1 At-least-once e idempotencia

* Índice único en Mongo: (topic, partition, offset)
* En PostgreSQL: deduplicación vía source_ids

### 3.2 “Raw primero”

* No procesar hasta guardar en Mongo

---

## 4. MongoDB

### 4.1 Diseño

* DB: hr_pro
* Collection: raw_messages

### 4.2 Campos

Incluye processing_status, orphan_*, error_*, claves normalizadas

### 4.3 Índices

Índices para estado, fullname, address, retry

---

## 5. Validación (Pydantic)

### 5.1 Validación previa a SQL

* Función central: validate_classified_buckets
* Usada en pipeline y Django Admin

### 5.2 Reglas

* Email: validación RFC
* Nombre: solo caracteres válidos
* Passport: normalizado (sin patrón fijo)
* Sex: solo M / F / vacío

### 5.3 Campos extra

* extra="allow"
* Campos desconocidos → unmapped_data

---

## 6. Redis

### 6.1 Rol

* Ensamblaje temporal
* No es fuente de verdad
* Antes de acumular en Redis, el pipeline canoniza `fullname`/`name`/`last_name` y elimina tratamientos iniciales (`Mr`, `Dr(a).`, etc.) con lista fija en `core/utils.py`; este estado curado es el que luego fluye a PostgreSQL.

### 6.2 TTL

* 30 minutos

---

## 7. Cadena de identidad

Orden:
Passport → Fullname → Address → Net

Reglas:

* Sin fuzzy matching
* Fullname/address solo si hay coincidencia única
* Net solo vía address

---

## 8. PostgreSQL

### 8.1 Clave

* passport UNIQUE NOT NULL

### 8.2 JSONB

* Datos por dominio en JSONB

### 8.3 Batch

* 50 registros o 1 segundo

### 8.4 Campos sensibles

* No overwrite automático
* Conflictos → tabla data_conflicts

---

## 9. Django

### 9.1 Admin

* Uso de django-unfold
* Incluye entrada de **Orphan reprocessing** dentro del propio Admin para operadores HR/staff
* Reprocessing con guardas operativas (filtros mínimos, rango máximo de fechas y ejecución por lotes de 500)
* Resolución manual de conflictos sensibles (`iban`, `salary`) con acciones Admin (approve/ignore) y trazabilidad de resolución

### 9.2 Políticas

* passport no editable
* resto editable

### 9.3 JSON UI

* django-jsonform
* esquema dinámico

---

## 10. API y seguridad

### 10.1 Enmascarado

* Siempre activo

### 10.2 Autenticación

* API Key opcional

---

## 11. Observabilidad

* Métricas en puerto 8001 (por defecto; configurable `METRICS_PORT`)
* Logs estructurados y enmascarados
* Contadores específicos de reconciliación/reprocessing para operación (`reconciliation_runs_total`, `reconciliation_stale_pending_promoted_total`, `reconciliation_cross_store_repaired_total`, `reprocess_batches_total`)

---

## 12. Testing

* pytest + SQLite in-memory

---

## 13. Docker

* Kafka, Mongo, Postgres, Redis
* pipeline como servicio

---

## 14. Trade-offs

* Reprocessing masivo requiere guardas para no impactar operación (filtro mínimo, rango de fechas, chunking)
* Fullname/address siguen siendo bridge keys no únicas (algunos orphans son estructuralmente inevitables)
* Reconciliación cross-store reduce inconsistencia, pero no sustituye una clave global upstream (`person_id`)

---

## 15. Mapa de código

* pipeline/: ingestión
* backend/: Django
* core/: utilidades
* scripts/: checks
* tests/: tests

---

## 16. API diseño

* Solo lectura
* filtros simples

---

## 17. Modelo

* Employee
* DataConflict

---

## 18. Seguridad

* Admin: datos reales
* API/logs: enmascarado

### 18.1 Observabilidad: Loguru, Prometheus y Grafana

* **Loguru** (`pipeline/consumer.py`, módulos de persistencia): salida **JSON serializada** a `logs/pipeline.json` (INFO) y `logs/orphans.json` (WARNING con `extra.type=orphan`), con **rotación 100 MB** y **retención 3 años**, alineado con `DataProcessingPrinciples.md` §19.1; consola con formato legible para desarrollo.
* **Prometheus**: el proceso del pipeline expone `prometheus_client` en **`/metrics`** (puerto `METRICS_PORT`, por defecto **8001**) desde `pipeline/main.py` + `pipeline/processor.py`. Los contadores son agregados operativos (`messages_processed_total`, `identity_resolution_success_total`, reconciliación, reprocesos); **no** sustituyen trazabilidad de negocio (Mongo/Postgres). El scrape en `monitoring/prometheus.yml` debe usar el **mismo** puerto.
* **Grafana**: definición declarativa bajo `monitoring/grafana/provisioning/` (datasource Prometheus apuntando al servicio `prometheus` en Compose) y dashboard JSON versionado en `monitoring/grafana/dashboards/` (paneles solo con métricas agregadas, sin PII en etiquetas).
* **Compose**: `docker-compose.yml` levanta Mongo, Postgres, Redis, **pipeline**, **prometheus** (9090) y **grafana** (3000); **Kafka queda fuera** (broker externo, p. ej. `localhost:29092` en el host). Opcional: `docker-compose.kafka.example.yml` solo para levantar Zookeeper+Kafka en local si hace falta.

---

## 19. Pendiente

* mejoras de reporting de calidad de datos por dominio
* visualización comparativa de ratio `matched/orphan/failed` por ventana temporal
* herramientas de diagnóstico rápido para cardinalidad de bridge keys (fullname/address)

---

## 20. Slides

1. problema
2. arquitectura
3. decisiones
4. identidad
5. validación
6. conflictos
7. operación
8. UI
9. roadmap

---

## Apéndice A. Guía de ejecución local (evaluación)

Los pasos detallados viven en el **[README.md](../README.md)** (sección *Guía de uso completa*). Aquí va un resumen alineado con la implementación:

1. **Requisitos**: Python ≥ 3.12, [uv](https://docs.astral.sh/uv/), Docker (Compose v2).
2. **Variables**: copiar `.env.example` → `.env` en la **raíz del repo**; los valores deben coincidir con `docker-compose.yml` (`POSTGRES_*`, `MONGO_*`). Django puede usar `DATABASE_URL` o, si falta, la URL construida a partir de `POSTGRES_*` en `backend/config/settings.py`.
3. **Bases de datos**: no hace falta crear manualmente la BD PostgreSQL si usas Compose: `POSTGRES_DB` se crea al arrancar el contenedor. MongoDB crea la base `hr_pro` y la colección `raw_messages` cuando el pipeline escribe la primera vez.
4. **Infraestructura**: `docker compose up -d` desde la raíz levanta Mongo, Postgres, Redis, pipeline, Prometheus y Grafana. El **broker Kafka** debe estar ya disponible fuera de ese fichero (típico **localhost:29092**); Postgres **5432**, Mongo **27017**, Redis **6379**; Prometheus **9090**; Grafana **3000** (admin/admin en el Compose de ejemplo; cambiar en producción).
5. **Dependencias Python**: `uv sync --all-groups` en la raíz.
6. **Carpeta de logs**: `mkdir -p logs` (el pipeline y `check_infra` la esperan).
7. **Migraciones Django**: `cd backend && uv run python manage.py migrate` (crea tablas `employees`, `data_conflicts`, etc.).
8. **Superusuario**: `uv run python manage.py createsuperuser` (mismo directorio `backend/`).
9. **Conflicto de puertos**: el pipeline expone métricas Prometheus en **8001** por defecto (Django puede usar **8000**). Si cambias `METRICS_PORT`, actualiza `monitoring/prometheus.yml` y el `ports:` de Compose para que coincidan.
10. **Pipeline**: en el host, `KAFKA_BOOTSTRAP_SERVERS=localhost:29092 uv run python -m pipeline.main` desde la raíz; tema Kafka por defecto `KAFKA_TOPIC=probando` (variable de entorno).
11. **Comprobación**: `uv run python scripts/check_infra.py` (Postgres con tabla `employees`, Mongo `hr_pro.raw_messages`, Redis, TCP a Kafka, carpeta `logs/`, y sondas HTTP opcionales a `/metrics`, Prometheus `/-/ready` y Grafana `/api/health`; omitir con `SKIP_OBSERVABILITY_CHECKS=1`).
12. **Tests**: `uv run pytest tests/ -q` (usa `config.settings_test`).

Si un enlace antiguo apuntaba a `SOLUTION_ARCHITECTURE.md`, debe apuntar a **`docs/ARQUITECTURA_SOLUCION.md`**.

---

## Apéndice B. Roles de la documentación

| Documento | Rol |
|-----------|-----|
| `DataProcessingPrinciples.md` | **Qué** hay que cumplir (constitución). |
| `docs/ARQUITECTURA_SOLUCION.md` (este) | **Cómo** está resuelto en código y **por qué**. |
| `docs/DEVELOPER_HANDOVER.md` | Handover técnico en **inglés** : mapa del repo, extensiones, tests. |
| `docs/PROYECTO_TREE_MAP.md` | Mapa detallado de estructura y responsabilidades de carpetas/archivos. |
| `README.md` | Propósito del proyecto, árbol y **uso paso a paso** para evaluadores. |

---

*Documento alineado con la implementación actual del repositorio.*

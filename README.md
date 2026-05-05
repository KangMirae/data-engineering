# HR Insights — Consumer de pipeline de datos

Sistema de pipeline en tiempo casi real: eventos HR desde **Kafka** → persistencia **MongoDB** (raw + estado) → **validación y normalización (Pydantic)** → **Redis** (ensamblaje temporal, TTL) → **PostgreSQL** (perfil de empleado unificado) → **Django** (Admin Unfold, panel, API REST con datos enmascarados).

| Documento | Uso |
|-----------|-----|
| [DataProcessingPrinciples.md](DataProcessingPrinciples.md) | **Política obligatoria**: cadena de identidad, campos sensibles, idempotencia, prohibiciones. |
| [docs/ARQUITECTURA_SOLUCION.md](docs/ARQUITECTURA_SOLUCION.md) | **Arquitectura y decisiones de diseño** (profundidad tipo “solución”, útil para presentaciones). |
| [docs/DEVELOPER_HANDOVER.md](docs/DEVELOPER_HANDOVER.md) | **Entrega a desarrolladores (inglés)**: mapa del código, flujos, extensiones, tests. |
| [docs/PROYECTO_TREE_MAP.md](docs/PROYECTO_TREE_MAP.md) | **Mapa detallado del repositorio**: árbol y rol de cada carpeta/archivo clave para onboarding. |
| [docs/PRESENTACION_PROYECTO_ES.md](docs/PRESENTACION_PROYECTO_ES.md) | **Guion de presentación** en español (slides + notas de presentador + diagramas Mermaid). |

---

## Propósito del proyecto

- Ingerir mensajes **at-least-once** desde Kafka sin corromper identidades: **pasaporte → nombre completo → dirección → datos de red**, sin *fuzzy matching*.
- Garantizar que **ningún dato entre en PostgreSQL sin validación Pydantic** y que **IBAN / salario** no se sobrescriban en conflicto sin pasar por resolución en Admin.
- Ofrecer a RRHH una **fuente de verdad en Postgres** y trazabilidad en **Mongo** para reprocesamiento.

---

## Árbol del repositorio (resumen)

```text
.
├── DataProcessingPrinciples.md   # política de datos
├── README.md
├── docs/
│   ├── ARQUITECTURA_SOLUCION.md    # decisiones técnicas (español)
│   ├── DEVELOPER_HANDOVER.md       # handover / mantenimiento (inglés)
│   ├── PROYECTO_TREE_MAP.md        # árbol detallado del proyecto
│   └── PRESENTACION_PROYECTO_ES.md # guion de presentación
├── docker-compose.yml              # Kafka, Zookeeper, Mongo, Postgres, Redis, pipeline, Prometheus, Grafana
├── pyproject.toml                  # Python >= 3.12, dependencias (uv)
├── core/                           # esquemas Pydantic, DB helpers, utilidades, validación compartida
├── pipeline/                       # consumer Kafka, Mongo, Redis, SQL, métricas
├── backend/
│   ├── config/                     # settings Django, settings_test
│   └── hr_system/                  # modelos, admin, API, plantillas
├── scripts/
│   └── check_infra.py              # comprobación rápida de infra y tablas
├── tests/                          # pytest
├── logs/                           # creación recomendada (pipeline + check_infra)
└── main.py                         # entrada alternativa según el repo
```

---

## Pila tecnológica

| Área | Tecnología |
|------|------------|
| Streaming | Kafka (Confluent 7.5), cliente `confluent-kafka` |
| Raw + estado | MongoDB, base `hr_pro`, colección `raw_messages` |
| Caché temporal | Redis (TTL 30 min en diseño) |
| Perfil integrado | PostgreSQL 15, `psycopg2`, micro-batch |
| Validación | Pydantic v2 |
| Aplicación | Django 6, django-unfold, django-jsonform, DRF, django-filter |
| Ejecución local | `uv`, Python **≥ 3.12** |
| Observabilidad | Prometheus (puerto configurable, por defecto **8000** en el pipeline), Grafana opcional en Compose |

---

## Guía de uso completa

Sigue los pasos **en orden**. Todas las rutas son relativas a la **raíz del clon** salvo que se indique `backend/`.

### 0. Requisitos previos

- **Python 3.12 o superior** instalado.
- **[uv](https://docs.astral.sh/uv/)** instalado (`curl -LsSf https://astral.sh/uv/install.sh | sh` u otro método oficial).
- **Docker Desktop** (o motor Docker + plugin Compose) con suficiente RAM para Kafka + Mongo + Postgres.

### 1. Clonar el repositorio

```bash
git clone https://github.com/Bootcamp-IA-P6/Proyecto8_DataEngineer_Equipo2.git
```

### 2. Variables de entorno (`.env` en la raíz)

1. Copia el ejemplo:

   ```bash
   cp .env.example .env
   ```

2. Edita **`.env`** en la raíz del proyecto (no dentro de `backend/`). Django carga este archivo vía `django-environ` desde `backend/config/settings.py` (`ROOT_DIR` apunta a la raíz).

3. **Campos imprescindibles** (deben ser coherentes con `docker-compose.yml`):

   - `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`
   - `MONGO_HOST`, `MONGO_PORT`, `MONGO_USER`, `MONGO_PASSWORD`
   - `REDIS_HOST`, `REDIS_PORT`
   - `SECRET_KEY`, `DEBUG` (para desarrollo local suele ser `DEBUG=True`)

4. **Opcional pero recomendable para Django** (evita ambigüedad):

   ```env
   DATABASE_URL=postgres://POSTGRES_USER:POSTGRES_PASSWORD@localhost:5432/POSTGRES_DB
   ```

   Si **no** defines `DATABASE_URL`, Django construye la URL por defecto a partir de `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`.

5. **Kafka (ejecución del pipeline en el host)** — el broker expuesto al host en Compose es **localhost:29092**:

   ```env
   KAFKA_BOOTSTRAP_SERVERS=localhost:29092
   ```

6. **Tema de Kafka** — por defecto el consumer usa la variable `KAFKA_TOPIC`; si no existe, el código usa el valor por defecto **`probando`**. Puedes fijarlo explícitamente:

   ```env
   KAFKA_TOPIC=probando
   ```

7. **Métricas del pipeline** — por defecto el servidor HTTP de Prometheus escucha en el puerto **8000**. Si vas a levantar Django en el mismo máquina, usa otro puerto para métricas o para Django (ver paso 9).

### 3. Levantar la infraestructura con Docker Compose

Desde la **raíz** del repo:

```bash
docker compose up -d
```

Esto arranca, entre otros: Zookeeper, Kafka, MongoDB, PostgreSQL, Redis, el servicio **pipeline** (si está definido en el `docker-compose.yml` actual), Prometheus y Grafana.

**Puertos habituales en el host:**

| Servicio | Puerto (host) |
|----------|----------------|
| Kafka (PLAINTEXT_HOST) | **29092** |
| PostgreSQL | **5432** |
| MongoDB | **27017** |
| Redis | **6379** |
| Métricas del contenedor `pipeline` (si publica 8000) | **8000** |
| Prometheus | **9090** |
| Grafana | **3000** |

**Creación de bases de datos:**

- **PostgreSQL**: la base indicada en `POSTGRES_DB` se crea automáticamente al inicializar el contenedor; **no** hace falta `createdb` manual si usas solo Compose.
- **MongoDB**: la base `hr_pro` y los documentos en `raw_messages` aparecen cuando el pipeline escribe por primera vez; no requiere script SQL aparte.

Comprueba que los contenedores estén arriba:

```bash
docker compose ps
```

### 4. Instalar dependencias Python

En la raíz:

```bash
uv sync --all-groups
```

Instala dependencias de runtime y grupo `dev` (pytest, etc.).

### 5. Migraciones de Django (esquema PostgreSQL de la app)

Las tablas de la aplicación HR (`employees`, `data_conflicts`, tablas de `auth`, etc.) las crea **Django**, no el script del pipeline.

```bash
cd backend
uv run python manage.py migrate
```

Si aparece error de conexión a Postgres, verifica que el contenedor esté en ejecución y que `POSTGRES_*` y/o `DATABASE_URL` en `.env` apunten a **localhost** y al mismo usuario/contraseña/base que definiste para Compose.

### 6. Usuario administrador (Admin de Django)

```bash
# sigue dentro de backend/
uv run python manage.py createsuperuser
```

Responde usuario, email y contraseña.

### 7. Ejecutar el servidor de desarrollo Django

**Importante:** el pipeline suele reservar el puerto **8000** para `/metrics`. Para evitar conflicto:

```bash
# desde backend/
uv run python manage.py runserver 8080
```

URLs útiles (ajusta host/puerto si cambias `8080`):

- **Panel / raíz**: `http://127.0.0.1:8080/`
- **Admin**: `http://127.0.0.1:8080/admin/`
- **API REST** (versión típica del proyecto): `http://127.0.0.1:8080/api/v1/`

### 9. Ejecutar el pipeline (consumer) en el host

Si **no** quieres depender del servicio `pipeline` de Docker y prefieres depurar en local, desde la **raíz** del repo (con `.env` cargado; `uv run` hereda el directorio actual):

```bash
cd ..   # vuelve a la raíz si estabas en backend/
export KAFKA_BOOTSTRAP_SERVERS=localhost:29092   # en Windows PowerShell: $env:KAFKA_BOOTSTRAP_SERVERS="localhost:29092"
uv run python -m pipeline.main
```

Opciones útiles:

```bash
# Sin servidor de métricas (libera el puerto 8000)
uv run python -m pipeline.main --no-metrics

# Métricas en otro puerto
uv run python -m pipeline.main --metrics-port 8001
```

Asegúrate de que el **topic** exista en Kafka y coincida con `KAFKA_TOPIC` (por defecto `probando`). Creación rápida del topic (ejemplo con imagen de Kafka de Confluent ya en la red de Compose):

```bash
docker compose exec kafka kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists --topic probando --partitions 1 --replication-factor 1
```

Para enviar un mensaje de prueba (JSON en una línea):

```bash
docker compose exec -T kafka kafka-console-producer --bootstrap-server kafka:9092 --topic probando <<'EOF'
{"passport":"AB1234567","name":"Test","last_name":"User","email":"test@example.com"}
EOF
```

(Ajusta el JSON a un dominio válido según tus esquemas; el consumer infiere `domain` de forma heurística.)

### 10. Comprobación de infraestructura

Desde la **raíz** del repositorio (el módulo `core/database.py` carga el `.env` de la raíz al importarse):

```bash
uv run python scripts/check_infra.py
```

Deberías ver líneas tipo `PostgreSQL: OK`, `MongoDB: OK`, `Redis: OK`, `Kafka broker TCP ...: OK`, y `logs/ directory: OK`. Si falla Postgres “employees missing”, ejecuta el paso 6 (`migrate`).

### 11. Tests automatizados

Desde la **raíz**:

```bash
uv run pytest tests/ -q
```

Usa `DJANGO_SETTINGS_MODULE=config.settings_test` definido en `pyproject.toml` (SQLite en memoria para tests).

### 12. Resolución rápida de problemas

| Síntoma | Acción |
|---------|--------|
| `Address already in use` en el puerto 8000 | Django en otro puerto (`runserver 8080`) o pipeline con `--metrics-port 8001` / `--no-metrics`. |
| Kafka no conecta desde el host | Usar `KAFKA_BOOTSTRAP_SERVERS=localhost:29092` (no `9092` del listener interno). |
| Django no conecta a Postgres | Comprobar `POSTGRES_HOST=localhost`, credenciales iguales que en Compose, contenedor `postgres` en ejecución. |
| Mongo auth failed | `MONGO_USER` / `MONGO_PASSWORD` deben coincidir con `MONGO_INITDB_ROOT_*` del servicio `mongodb` en Compose. |
| `fullname` llega con `Dr(a).` / `Mr` en PostgreSQL | El pipeline actual canoniza `fullname`/`name`/`last_name` antes de acumular en Redis (se eliminan tratamientos iniciales por lista fija). Si ves filas antiguas con título, requieren reprocesamiento para actualizar estado procesado. |
| Necesito reprocesar orphan manualmente | En Django Admin, usa **Orphan reprocessing** desde la navegación o desde la lista de Employees. Permite `Reprocess selected` y `Reprocess filtered`; la fuente es siempre Mongo `raw_messages` (no logs). |
| `sex` llega como `ND` / `N/A` y no debería fallar | Política actual: esos códigos se mapean de forma determinista a `UNKNOWN` en estado procesado (`M`/`F`/`UNKNOWN`). El payload raw en Mongo no se altera. |
| Un registro se queda en `pending` y espero que pase a orphan por TTL | El consumer ejecuta reconciliación de `pending` antiguos y los promueve a `orphan`, registrando el evento también en `logs/orphans.json`. |
| `Reprocess filtered` tarda mucho o no termina con filtros amplios | Se añadieron guardas operativas: requiere al menos un filtro, rango de fechas máximo de 31 días y ejecución en lotes de 500 por ciclo. |
| Quiero ordenar la lista de orphan en Admin | La pantalla de **Orphan reprocessing** soporta ordenación por `created_at`, `retry_count`, `domain`, `orphan_reason`, `orphan_type` en `asc/desc`. |

---

## Documentación ampliada

- **[docs/ARQUITECTURA_SOLUCION.md](docs/ARQUITECTURA_SOLUCION.md)** — decisiones de diseño y apéndices (incluye **Apéndice A** enlazado con esta guía de uso).
- **[docs/DEVELOPER_HANDOVER.md](docs/DEVELOPER_HANDOVER.md)** — guía en **inglés** para el equipo que mantenga el código tras la entrega : rutas de módulos, flujos, puntos de extensión, convención de **comentarios/docstrings solo en inglés**.
- **[docs/PROYECTO_TREE_MAP.md](docs/PROYECTO_TREE_MAP.md)** — descripción detallada del árbol del repo y responsabilidad de cada módulo.

---

## Licencia

Si existe un archivo `LICENSE` en la raíz, aplica ese texto; en caso contrario, sigue la política de tu organización.

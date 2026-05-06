# HR Insights — Consumer de pipeline de datos

Sistema de pipeline en tiempo casi real: eventos HR desde **Kafka** → persistencia **MongoDB** (raw + estado) → **validación y normalización (Pydantic)** → **Redis** (ensamblaje temporal, TTL) → **PostgreSQL** (perfil de empleado unificado) → **Django** (Admin Unfold, panel, API REST con datos enmascarados).

| Documento | Uso |
|-----------|-----|
| [DataProcessingPrinciples.md](DataProcessingPrinciples.md) | **Política obligatoria**: cadena de identidad, campos sensibles, idempotencia, prohibiciones. |
| [docs/ARQUITECTURA_SOLUCION.md](docs/ARQUITECTURA_SOLUCION.md) | **Arquitectura y decisiones de diseño** (profundidad tipo “solución”, útil para presentaciones). |
| [docs/DEVELOPER_HANDOVER.md](docs/DEVELOPER_HANDOVER.md) | **Entrega a desarrolladores (inglés)**: mapa del código, flujos, extensiones, tests. |
| [docs/PROYECTO_TREE_MAP.md](docs/PROYECTO_TREE_MAP.md) | **Mapa detallado del repositorio**: árbol y rol de cada carpeta/archivo clave para onboarding. |
| [docs/PRESENTACION_PROYECTO_ES.md](docs/PRESENTACION_PROYECTO_ES.md) | **Guion de presentación** en español (slides + notas de presentador + diagramas Mermaid). |
| [docs/DATA_FLOW_BY_SCENARIO.md](docs/DATA_FLOW_BY_SCENARIO.md) | **Flujos por situación** (Kafka→Mongo→Redis→Postgres) con funciones y archivos de referencia. |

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
├── docker-compose.yml              # Mongo, Postgres, Redis, pipeline, Prometheus, Grafana (Kafka = externo)
├── docker-compose.kafka.example.yml # Opcional: Kafka+Zookeeper en Docker si no usas broker externo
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
| Observabilidad | Prometheus (puerto configurable, por defecto **8001** en el pipeline para no chocar con Django en 8000), Grafana opcional en Compose |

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

5. **Kafka (broker externo)** — el `docker-compose.yml` del repo **no** levanta Kafka. Suele usarse un broker ya disponible en **localhost:29092** (u otra dirección). Para ejecutar el **pipeline en el host**:

   ```env
   KAFKA_BOOTSTRAP_SERVERS=localhost:29092
   ```

   Para el **pipeline dentro de Docker** apuntando al mismo broker en el host, el Compose ya propone `host.docker.internal:29092` por defecto; si tu broker está en otra máquina, pon la URL completa en `KAFKA_BOOTSTRAP_SERVERS` en `.env`.

6. **Tema de Kafka** — por defecto el consumer usa la variable `KAFKA_TOPIC`; si no existe, el código usa el valor por defecto **`probando`**. Puedes fijarlo explícitamente:

   ```env
   KAFKA_TOPIC=probando
   ```

7. **Métricas del pipeline** — por defecto el exportador escucha en el puerto **8001** (`METRICS_PORT`). Django en desarrollo suele usar **8000**; si necesitas otro puerto para métricas, cambia `METRICS_PORT` y alinea `monitoring/prometheus.yml` (target `pipeline:<puerto>`).

8. **Mongo con usuario root (Compose de este repo)** — si usas las credenciales por defecto del `docker-compose.yml` (`root` / `example`), define `MONGO_AUTH_SOURCE=admin` en `.env` para que el URI incluya `authSource` correcto.

### 3. Levantar la infraestructura con Docker Compose

Desde la **raíz** del repo:

```bash
docker compose up -d
```

Esto arranca: MongoDB, PostgreSQL, Redis, servicio **pipeline**, Prometheus y Grafana. **Kafka no forma parte de este Compose**: debe existir un broker accesible (típicamente en el host en **29092** u otro host/puerto que definas en `KAFKA_BOOTSTRAP_SERVERS`).

El servicio **pipeline** declara `env_file: .env` en la raíz: credenciales y demás variables salen de tu `.env`. Solo se **sobrescriben** `POSTGRES_HOST`, `MONGO_HOST` y `REDIS_HOST` a los nombres de servicio Docker (`postgres`, `mongo`, `redis`). Para Kafka desde el contenedor hacia el broker en tu máquina, en `.env` usa `KAFKA_BOOTSTRAP_SERVERS=host.docker.internal:29092` (no `localhost:29092`).

**Puertos habituales en el host (Compose):**

| Servicio | Puerto (host) |
|----------|----------------|
| PostgreSQL | **5432** |
| MongoDB | **27017** |
| Redis | **6379** |
| Métricas del contenedor `pipeline` (`/metrics`, puerto por defecto **8001**) | **8001** |
| Prometheus | **9090** |
| Grafana | **3000** |

#### Qué es Prometheus aquí (y por qué en :9090 “no ves datos de negocio”)

- **Prometheus** es un servidor que **raspa** (pull) periódicamente el endpoint HTTP **`/metrics`** del pipeline. En `monitoring/prometheus.yml` hay **dos destinos** a propósito: `pipeline:8001` (pipeline en Docker) y `host.docker.internal:8001` (pipeline en el host con `uv run`). **Es normal que uno esté UP y el otro DOWN** según dónde ejecutes el consumer.
- Enlaces útiles (evitan “páginas vacías” si no sabes dónde clicar):
  - **Estado de scrape:** `http://localhost:9090/targets`
  - **Consultas / gráfico:** `http://localhost:9090/query` — prueba `up{job="hr-pro-pipeline"}` o `sum(rate(messages_processed_total[5m]))` y **Execute**.
- **Texto crudo** del exportador (solo con el pipeline en marcha): `http://localhost:8001/metrics`
- Más detalle y queries de ejemplo: **`monitoring/README.md`**.

#### Cómo ver Grafana

- URL: **`http://localhost:3000`**
- Usuario / contraseña por defecto en este `docker-compose.yml`: **`admin`** / **`admin`** (cámbialos en producción).
- Tras entrar: menú **Dashboards** (icono de cuatro cuadrados) → **Browse** → abre el dashboard provisionado **«HR Insights — Pipeline»** (métricas agregadas del pipeline).
- Alternativa: **Explore** → elige datasource **Prometheus** → escribe la misma expresión PromQL que en Prometheus (Graph).

**Kafka externo:** con `env_file: .env`, el valor de `KAFKA_BOOTSTRAP_SERVERS` del `.env` llega tal cual al contenedor `pipeline`. Para un broker en el **host** en el puerto 29092, pon `KAFKA_BOOTSTRAP_SERVERS=host.docker.internal:29092` en `.env` cuando ejecutes el pipeline con este Compose. Si ejecutas el pipeline **en el host** (`uv run python -m pipeline.main`), usa `localhost:29092`. Si quieres Kafka solo en Docker para pruebas, levanta aparte `docker-compose.kafka.example.yml`.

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

**Importante:** el pipeline usa por defecto el puerto **8001** para `/metrics` (Django puede seguir en **8000**). Si cambias el puerto:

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
# Sin servidor de métricas
uv run python -m pipeline.main --no-metrics

# Métricas en otro puerto
uv run python -m pipeline.main --metrics-port 8001
```

Asegúrate de que el **topic** exista en Kafka y coincida con `KAFKA_TOPIC` (por defecto `probando`). Con broker en **localhost:29092** y herramientas de Confluent en el `PATH`:

```bash
kafka-topics --bootstrap-server localhost:29092 --create --if-not-exists --topic probando --partitions 1 --replication-factor 1
```

Para enviar un mensaje de prueba (JSON en una línea; mismo requisito de CLI contra tu broker externo):

```bash
kafka-console-producer --bootstrap-server localhost:29092 --topic probando <<'EOF'
{"passport":"AB1234567","name":"Test","last_name":"User","email":"test@example.com"}
EOF
```

(Ajusta el JSON a un dominio válido según tus esquemas; el consumer infiere `domain` de forma heurística.)

### 10. Comprobación de infraestructura

Desde la **raíz** del repositorio (el módulo `core/database.py` carga el `.env` de la raíz al importarse):

```bash
uv run python scripts/check_infra.py
```

Deberías ver líneas tipo `PostgreSQL: OK`, `MongoDB: OK`, `Redis: OK`, `Kafka broker TCP ...: OK`, y `logs/ directory: OK`. Tras un `docker compose up -d` completo, la sección **Observability** intentará HTTP a `/metrics` en el puerto por defecto **8001**, Prometheus `/-/ready` (9090) y Grafana `/api/health` (3000); si no tienes esos servicios, define `SKIP_OBSERVABILITY_CHECKS=1`. Si falla Postgres “employees missing”, ejecuta el paso 6 (`migrate`).

### 11. Tests automatizados

Desde la **raíz**:

```bash
uv run pytest tests/ -q
```

Usa `DJANGO_SETTINGS_MODULE=config.settings_test` definido en `pyproject.toml` (SQLite en memoria para tests).

### 12. Resolución rápida de problemas

| Síntoma | Acción |
|---------|--------|
| `Address already in use` en el puerto de métricas | Cambia `METRICS_PORT` y `monitoring/prometheus.yml` (target `pipeline:<puerto>`) o usa `--metrics-port` / `--no-metrics`. Por defecto las métricas van en **8001**. |
| Kafka no conecta desde el host | Usar `KAFKA_BOOTSTRAP_SERVERS=localhost:29092` (no `9092` del listener interno). |
| Django no conecta a Postgres | Comprobar `POSTGRES_HOST=localhost`, credenciales iguales que en Compose, contenedor `postgres` en ejecución. |
| Mongo auth failed | `MONGO_USER` / `MONGO_PASSWORD` deben coincidir con `MONGO_INITDB_ROOT_*` del servicio `mongo` en Compose; con usuario **root** usa `MONGO_AUTH_SOURCE=admin`. |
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

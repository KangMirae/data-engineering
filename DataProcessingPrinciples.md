# 📄 Data Processing Principles & Rules v4.0

**HR Insights — Constitución Técnica del Pipeline de Datos**
**Estado:** Versión consolidada y acordada
**Idioma del documento:** Español técnico y formal

> Todas las decisiones técnicas de este documento son obligatorias. No se permiten interpretaciones ambiguas, atajos de identidad, fuzzy matching ni reglas implícitas.
> La prioridad absoluta del sistema es la integridad de los datos de RRHH. Un dato ausente es aceptable. Un dato asignado a la persona incorrecta es inaceptable.

---

# 1. Project Overview

## 1.1 Objetivo

* **Usuario final:** Profesionales de RRHH y tomadores de decisiones de HR Insights.
* **Propósito principal:** Unificar fragmentos de datos dispersos en perfiles de empleados completos, consistentes y auditables.
* **Valor aportado:** Permitir análisis estratégico, reporting fiable, centralización de información y optimización de operaciones de personal.

## 1.2 Definición del sistema

> Este sistema proporciona información consolidada, validada y trazable de empleados para optimizar la gestión de RRHH.

## 1.3 Alcance funcional

El sistema consume mensajes desde Kafka, preserva el raw en MongoDB, procesa y valida los datos mediante Python/Pydantic, utiliza Redis como estado intermedio de ensamblaje, persiste el resultado curado en PostgreSQL y permite supervisión/resolución manual mediante Django Admin.

Flujo general:

```text
Kafka → Consumer → MongoDB Raw → Processing/Pydantic → Redis → PostgreSQL → Django Admin
```

## 1.4 Dominios de datos esperados

El productor puede emitir fragmentos pertenecientes a cinco dominios:

| Dominio           | Campos esperados                                                                       | Anchor disponible |
| ----------------- | -------------------------------------------------------------------------------------- | ----------------- |
| Personal Data     | `name`, `lastname`, `sex`, `telfnumber`, `passport`, `email`                           | `passport`        |
| Location Data     | `fullname`, `city`, `address`                                                          | `fullname`        |
| Professional Data | `fullname`, `company`, `company_address`, `company_telfnumber`, `company_email`, `job` | `fullname`        |
| Bank Data         | `passport`, `iban`, `salary`                                                           | `passport`        |
| Net Data          | `address`, `ipv4`                                                                      | `address`         |

Regla obligatoria:

```text
El pipeline debe diseñarse asumiendo que no todos los fragmentos contienen passport.
El pipeline no puede inventar una relación de identidad que no exista en los datos.
```

---

# 2. Data Sources & Storage Boundaries

## 2.1 Fuente de datos

* **Fuente primaria de eventos:** Kafka.
* **Modo de entrega asumido:** At least once.
* **Consecuencia:** El mismo mensaje puede llegar más de una vez y el sistema debe ser idempotente.

## 2.2 MongoDB Raw

* **Colección principal:** `raw_messages`.
* **Responsabilidad:** Preservar el mensaje original de Kafka y el estado de procesamiento asociado.

Principios obligatorios:

* Los datos originales no se modifican.
* Los datos originales no se eliminan.
* Todo mensaje aceptado debe poder reprocesarse desde MongoDB.
* MongoDB es la única fuente autorizada para reprocessing.
* Los logs nunca son fuente de reprocessing.

## 2.3 PostgreSQL Processed Store

* **Tabla principal:** `employees`.
* **Responsabilidad:** Almacenar el estado final curado, consultable y operacional del empleado.
* **Fuente de verdad de datos procesados:** PostgreSQL.

## 2.4 Redis Intermediate State

* **Responsabilidad:** Ensamblaje temporal de fragmentos, hot look-up e identity promotion en tiempo real.
* **Persistencia:** Volátil.
* **TTL:** 30 minutos.
* **Fuente de verdad:** No.
* **Fuente de reprocessing:** No.

## 2.5 Logs

* **Archivos:** `logs/pipeline.json` y `logs/orphans.json`.
* **Responsabilidad:** Auditoría operativa y diagnóstico.
* **Fuente de reprocessing:** No.
* **PII:** Siempre enmascarada.

## 2.6 Boundary Matrix

| Almacén / capa | Raw original | Estado de procesamiento | Ensamblaje temporal | Fuente processed | Reprocessing | Auditoría |
| -------------- | -----------: | ----------------------: | ------------------: | ---------------: | -----------: | --------: |
| MongoDB        |           Sí |                      Sí |                  No |               No |           Sí |   Parcial |
| Redis          |           No |                Temporal |                  Sí |               No |           No |        No |
| PostgreSQL     |           No |                   Final |                  No |               Sí |           No |   Parcial |
| Logs           |           No |                Snapshot |                  No |               No |           No |        Sí |
| Prometheus (TSDB / scrape de `/metrics` del pipeline) | No | No (solo contadores y series agregadas operativas) | No | No | No | Operativa (no negocio por empleado) |
| Grafana (dashboards / alertas) | No | No | No | No | No | Visualización de lo ya agregado y sin PII (véase 19.7) |

Regla:

```text
Prometheus y Grafana observan salud y carga del pipeline; no sustituyen MongoDB ni PostgreSQL en preguntas de identidad o payload.
```

---

# 3. Identity & Matching Principles

## 3.1 Principio rector de identidad

La identidad del sistema se resuelve estrictamente mediante la siguiente cadena:

```text
Passport → Fullname → Address → Net Data
```

Reglas obligatorias:

1. `passport` es la única master key.
2. `fullname` es bridge key secundaria.
3. `address` es bridge key terciaria.
4. Net Data solo puede entrar al empleado mediante `address`, y solo si ese address ya pertenece a un empleado identificado por `passport`.
5. No se permite saltar ningún eslabón de la cadena.

Prohibiciones explícitas:

```text
Está prohibido unir Net Data directamente a passport.
Está prohibido unir Net Data directamente a fullname.
Está prohibido crear employees usando solo fullname.
Está prohibido crear employees usando solo address.
Está prohibido usar address como sustituto de passport.
Está prohibido usar fullname como identificador único de persona.
```

## 3.2 Jerarquía de claves

| Nivel                 | Campo      | Confianza | Uso permitido                                                |
| --------------------- | ---------- | --------- | ------------------------------------------------------------ |
| Master key            | `passport` | Strong    | Crear o identificar `employees`                              |
| Bridge key secundaria | `fullname` | Medium    | Asociar Location/Professional a un employee existente        |
| Bridge key terciaria  | `address`  | Weak      | Asociar Net Data a un employee existente con location previa |

## 3.3 Passport

Reglas:

1. `passport` identifica inequívocamente un empleado.
2. `passport` es `UNIQUE NOT NULL` en PostgreSQL.
3. Un nuevo `passport` crea un nuevo empleado.
4. `passport` no se actualiza.
5. Si llega un valor de `passport` distinto, se considera otra persona.
6. `passport` no participa en conflict resolution como campo editable.

## 3.4 Fullname

Reglas:

1. `fullname` no es identificador maestro.
2. `fullname` puede repetirse entre empleados.
3. `fullname` permite conectar Location Data y Professional Data únicamente si el match exacto normalizado apunta a un único employee.
4. `fullname` no puede crear un registro en `employees`.
5. `fullname` no puede resolver ambigüedad por sí mismo.

## 3.5 Address

Reglas:

1. `address` no es identificador maestro.
2. `address` puede repetirse entre empleados.
3. `address` solo puede conectar Net Data si existe previamente en `employees.location_data` asociado a un employee con `passport`.
4. `address` no puede crear un registro en `employees`.
5. `address` no puede utilizarse antes de que Location Data haya sido asociada a un employee.

## 3.6 Normalización previa al matching

Toda comparación de identidad se realiza después de normalización.

| Campo             | Normalización                                                              |
| ----------------- | -------------------------------------------------------------------------- |
| `passport`        | `uppercase`, `trim`, eliminar todo excepto `[A-Z0-9]`                      |
| `fullname`        | Tras el paso de honoríficos (véase 3.6.0), `lowercase`, `trim`, eliminar espacios redundantes y caracteres especiales |
| `address`         | `lowercase`, `trim`, eliminar espacios redundantes y caracteres especiales (**sin** eliminar honoríficos de persona: evita alterar topónimos tipo «Calle Doctor …») |
| `email`           | `lowercase`, `trim`                                                        |
| nombres de campos | `lowercase`, espacios convertidos a `_`                                    |

### 3.6.0 Tratamientos y honoríficos en `fullname` (lista fija, determinista)

Antes de la validación de caracteres del nombre y antes de la normalización de la tabla para `fullname`, se eliminan **solo** los tokens iniciales que, tras quitar puntuación y paréntesis y comparar en minúsculas solo con letras ASCII, coincidan con la lista fija implementada en código (`FULLNAME_LEADING_HONORIFICS` en `core/utils.py`). Ejemplos: `Mr.`, `Mrs`, `Ms`, `Dr.`, `Dr(a).` / `Dra.`, `Sr.`, `Sra.`, `Srta.`, `Prof.`, `Ing.`, `Lic.`, etc., según esa lista.

* Se aplica **Unicode NFKC** y normalización de espacios (incl. NBSP) antes de tokenizar; tratamientos pegados al nombre sin espacio (`Mr.Charles`, `MrCharles`, `drenzo` → `Enzo`) siguen reglas **deterministas** de frontera: títulos cortos (`mr`, `dr`, `sra`, …) sin separador visible solo se retiran si el resto es alfabético y, en minúsculas «pegadas», tiene **al menos cuatro letras** (evita trocear palabras tipo «drug» en `dr` + `ug`); títulos más largos (`prof`, `ing`, …) exigen punto/guion o mayúscula inicial del nombre (no se despoja «profiling»).
* Los campos `PersonalData.name` y `PersonalData.last_name` usan **la misma eliminación inicial de honoríficos**, para el caso en que el productor incluya «Mr …» solo en `name`.
* **No** se infiere `sex` a partir de «Mr» / «Mrs» / «Ms» u otros tratamientos.
* **No** es fuzzy matching: es coincidencia exacta de token frente a un conjunto cerrado documentado en código.
* Los mensajes **raw** en MongoDB no se reescriben; el valor curado almacenado en dominios Location/Professional y las claves `normalized_fullname` reflejan el `fullname` ya sin esos prefijos iniciales.

Regla:

```text
El matching se realiza solo con exact match sobre valores normalizados.
```

### 3.6.1 Validación de formato obligatoria (determinista, sin fuzzy)

Además de la normalización de la tabla anterior, los modelos Pydantic (`PersonalData`, `LocationData`, `ProfessionalData`, etc.) aplican **reglas fijas** antes de escribir en Redis/PostgreSQL. La misma validación se aplica al guardar desde **Django Admin** sobre los JSONB de dominio, para que RRHH no pueda introducir datos que el pipeline rechazaría.

| Regla | Comportamiento |
| ----- | -------------- |
| `email`, `company_email` | Tras `trim` (y `lowercase` donde ya aplica la política), debe cumplir sintaxis RFC vía `email-validator`; si no, error de validación. |
| `name`, `last_name`, `fullname` (datos de persona) | Solo caracteres Unicode de letra (categoría `L*`), espacio, guion (`-`) y apóstrofe (`'` / `’`); cualquier otro símbolo (p. ej. paréntesis o `@` en el nombre) → error. **No** es coincidencia aproximada: es un conjunto de caracteres permitidos explícito. |
| `sex` | Valores canónicos: `M`, `F`, `UNKNOWN` o vacío. Cadenas legadas `male` / `female` (o listas de un elemento equivalentes) se normalizan a `M` / `F`; códigos desconocidos permitidos (p. ej. `ND`, `N/D`, `NA`, `N/A`, `X`, `U`) se normalizan a `UNKNOWN` por lista fija. |
| `passport` | **No** se impone un patrón MRZ fijo por país. Tras la normalización de la tabla (solo `[A-Z0-9]`), debe quedar al menos un carácter y no superar la longitud máxima de la columna (`VARCHAR(50)`). |

Si la validación falla en la ingesta: `processing_status = failed`, `error_code = VALIDATION_ERROR`, `error_details` con el motivo. En Admin: el formulario muestra el error y **no** persiste el cambio hasta que los datos cumplan el esquema.

### 3.6.2 Matriz de manejo de valores desconocidos (policy matrix)

| Campo / grupo | Política | Acción |
| ------------- | -------- | ------ |
| `passport` | `strict_fail` | Si tras normalización no queda valor utilizable o excede límites de columna, `failed + VALIDATION_ERROR`. |
| `fullname` (persona) | `strict_fail` | Debe cumplir conjunto permitido de caracteres; sin fuzzy. Si no cumple, `failed + VALIDATION_ERROR`. |
| `address` | `normalize_and_continue` | Normalizar para lookup exacto; no usar fuzzy. Si no permite resolución de identidad, deriva a `orphan` según cadena de identidad. |
| `sex` | `map_unknown_and_continue` | Mapear `M/F` y equivalentes; códigos desconocidos permitidos por lista fija → `UNKNOWN`. Solo formatos no soportados (tipo no textual no vacío) fallan validación. |
| `email` / `company_email` | `strict_fail` | Debe cumplir RFC; si no, `failed + VALIDATION_ERROR`. |
| Campos extra no modelados | `quarantine_only` | Persistir en `unmapped_data`; no bloquear por sí mismos el flujo. |

Reglas:

1. Esta matriz aplica tanto a pipeline como a edición en Django Admin.
2. El payload raw en MongoDB no se reescribe; las transformaciones aplican al estado procesado.
3. `map_unknown_and_continue` debe ser determinista con listas fijas versionadas en código (sin heurísticas).

## 3.7 Prohibición de fuzzy matching

No se usa fuzzy matching bajo ninguna circunstancia.

Opciones descartadas:

* Levenshtein distance.
* Token sort ratio.
* Umbrales 0.85 / 0.90.
* Coincidencia parcial por tokens.
* Coincidencia aproximada de direcciones.

Motivo:

```text
Un merge incorrecto en datos de RRHH puede asignar IBAN, salario o información personal a la persona equivocada. El riesgo legal y operativo es inaceptable.
```

---

# 4. Identity Chain Execution

## 4.1 Fase 1 — Passport crea o identifica employee

Un mensaje con `passport` puede crear o identificar un employee.

Casos:

| Dominio                              | Acción                                                                         |
| ------------------------------------ | ------------------------------------------------------------------------------ |
| Personal Data con passport           | Crear/actualizar employee y construir `fullname` a partir de `name + lastname` |
| Bank Data con passport               | Crear/actualizar employee y guardar `bank_data` si valida                      |
| Otro dominio con passport inesperado | Validar, preservar raw y procesar solo si cumple schema permitido              |

Regla:

```text
passport presente es condición suficiente para crear un registro en employees.
```

Sin embargo:

```text
Un registro creado por Bank Data puede no tener fullname todavía.
En ese caso no puede disparar look-back por fullname hasta que llegue Personal Data con name + lastname o un fullname válido permitido por schema.
```

## 4.2 Fase 2 — Fullname conecta Location y Professional

Location Data y Professional Data contienen `fullname`, pero no `passport`.

Proceso:

1. Normalizar `fullname`.
2. Buscar employees con `normalized_fullname` igual.
3. Contar matches.
4. Aplicar regla de cardinalidad.

Regla de cardinalidad:

| Resultado del match | Acción                                                                                                |
| ------------------: | ----------------------------------------------------------------------------------------------------- |
|         0 employees | `processing_status = orphan`, `orphan_type = soft_orphan`, `orphan_reason = no_matching_record`       |
|          1 employee | Merge automático permitido                                                                            |
|   2 o más employees | `processing_status = orphan`, `orphan_type = soft_orphan`, `orphan_reason = ambiguous_fullname_match` |

Regla obligatoria:

```text
Location Data y Professional Data solo se fusionan automáticamente si normalized_fullname apunta a exactamente un employee.
```

## 4.3 Fase 3 — Address conecta Net Data

Net Data contiene `address`, pero no `passport` ni `fullname`.

Proceso:

1. Normalizar `address`.
2. Buscar employees cuya `normalized_address` coincida.
3. Confirmar que el address procede de `location_data` previamente asociada a un employee con `passport`.
4. Contar matches.
5. Aplicar regla de cardinalidad.

Regla de cardinalidad:

| Resultado del match | Acción                                                                                               |
| ------------------: | ---------------------------------------------------------------------------------------------------- |
|         0 employees | `processing_status = orphan`, `orphan_type = soft_orphan`, `orphan_reason = no_matching_record`      |
|          1 employee | Merge automático permitido                                                                           |
|   2 o más employees | `processing_status = orphan`, `orphan_type = soft_orphan`, `orphan_reason = ambiguous_address_match` |

Regla obligatoria:

```text
Net Data nunca crea employees.
Net Data solo se fusiona si normalized_address apunta a exactamente un employee ya identificado por passport.
```

## 4.4 Identity collision retroactiva

Puede ocurrir que un fragmento se haya fusionado correctamente cuando solo existía un employee con cierto `normalized_fullname`, y más tarde aparezca otro employee con el mismo `normalized_fullname`.

Ejemplo:

```text
10:00 Employee A creado con fullname = Maria Garcia
10:01 Location Maria Garcia se fusiona con Employee A
10:05 Employee B creado con fullname = Maria Garcia
```

Reglas:

1. El sistema no ejecuta rollback automático de merges ya aplicados.
2. El sistema registra un WARNING con `warning_code = IDENTITY_COLLISION_DETECTED`.
3. Desde el momento en que el bridge key se vuelve ambiguo, cualquier nuevo fragmento basado en ese `normalized_fullname` queda bloqueado para merge automático.
4. Los nuevos fragmentos quedan como `soft_orphan` con `orphan_reason = ambiguous_fullname_match`.
5. El mismo principio aplica a `normalized_address` con `orphan_reason = ambiguous_address_match`.

Regla de seguridad:

```text
El sistema no corrige retroactivamente por inferencia. Solo bloquea futuros merges ambiguos.
```

---

# 5. Identity Promotion

## 5.1 Definición

Identity Promotion es el proceso por el cual un mensaje con una clave más fuerte permite recuperar fragmentos anteriores que estaban incompletos.

Regla principal:

```text
Identity Promotion se ejecuta automáticamente cuando llega un mensaje con passport o cuando una location_data válida introduce un address nuevo asociado a un employee.
```

No es un proceso completamente manual.
No se ejecuta en todos los mensajes.
No escanea MongoDB completo.
No salta la cadena de identidad.

## 5.2 Hot + Cold Look-back

Toda promoción debe consultar dos capas:

| Capa           | Tecnología | Propósito                                               |
| -------------- | ---------- | ------------------------------------------------------- |
| Hot lookup     | Redis      | Encontrar fragmentos recientes aún no expirados         |
| Cold look-back | MongoDB    | Encontrar fragmentos ya clasificados como `soft_orphan` |

Regla obligatoria:

```text
Consultar solo MongoDB está prohibido porque puede perder fragmentos calientes aún presentes en Redis.
Consultar solo Redis está prohibido porque puede perder fragmentos fríos ya expirados como soft_orphan.
```

## 5.3 Promotion Fase A — Passport → Fullname

Esta fase se ejecuta cuando llega un mensaje con `passport` y existe o puede construirse `normalized_fullname`.

Pasos:

1. Guardar raw en MongoDB.
2. Validar con Pydantic.
3. Normalizar `passport`.
4. Construir `normalized_fullname` desde `name + lastname` si el dominio lo permite.
5. Crear o actualizar employee por `passport`.
6. Consultar Redis: `fullname:{normalized_fullname}`.
7. Consultar MongoDB por soft_orphans con el mismo `normalized_fullname`.
8. Fusionar únicamente Location/Professional si la cardinalidad final del fullname es exactamente 1.
9. Marcar fragmentos fusionados como `matched`.
10. Eliminar claves Redis consumidas.

Consulta MongoDB obligatoria:

```javascript
db.raw_messages.find({
  processing_status: "orphan",
  orphan_type: "soft_orphan",
  normalized_fullname: "<normalized_fullname>",
  domain: { $in: ["location", "professional"] }
})
```

Regla de carga:

```text
Esta consulta solo se ejecuta cuando llega un mensaje con passport y normalized_fullname disponible.
```

## 5.4 Promotion Fase B — Fullname → Address → Net Data

Esta fase solo se ejecuta después de que Location Data haya sido asociada a un employee con `passport`.

Pasos:

1. Obtener `normalized_address` desde la Location Data ya fusionada.
2. Confirmar que el employee tiene `passport`.
3. Consultar Redis: `address:{normalized_address}`.
4. Consultar MongoDB por soft_orphans de dominio `net` con ese `normalized_address`.
5. Contar employees con ese `normalized_address`.
6. Fusionar Net Data solo si la cardinalidad es exactamente 1.
7. Marcar fragmentos fusionados como `matched`.
8. Eliminar claves Redis consumidas.

Consulta MongoDB obligatoria:

```javascript
db.raw_messages.find({
  processing_status: "orphan",
  orphan_type: "soft_orphan",
  normalized_address: "<normalized_address>",
  domain: "net"
})
```

Prohibición:

```text
No se permite ejecutar address look-back directamente desde un mensaje con passport si todavía no existe location_data asociada al employee.
```

## 5.5 Single-query indexed look-back

Cada fase de look-back debe resolverse mediante consulta indexada.

No se permite:

* Escanear toda la colección `raw_messages`.
* Hacer búsqueda por regex.
* Hacer fuzzy search.
* Ejecutar look-back en todos los mensajes.
* Ejecutar look-back por address antes de location merge.

---

# 6. Data Model

## 6.1 PostgreSQL — Tabla `employees`

```sql
CREATE TABLE employees (
    id                      SERIAL PRIMARY KEY,
    passport                VARCHAR(50) UNIQUE NOT NULL,
    fullname                VARCHAR(200),
    normalized_fullname     VARCHAR(200),
    normalized_address      VARCHAR(300),

    personal_data           JSONB,
    bank_data               JSONB,
    location_data           JSONB,
    professional_data       JSONB,
    net_data                JSONB,
    unmapped_data           JSONB DEFAULT '{}',

    source_ids              JSONB DEFAULT '[]',
    source_timestamps       JSONB DEFAULT '{}',

    has_pending_conflicts   BOOLEAN DEFAULT FALSE,

    created_at              TIMESTAMP DEFAULT NOW(),
    updated_at              TIMESTAMP DEFAULT NOW()
);
```

Índices obligatorios:

```sql
CREATE UNIQUE INDEX idx_employees_passport
ON employees(passport);

CREATE INDEX idx_employees_normalized_fullname
ON employees(normalized_fullname);

CREATE INDEX idx_employees_normalized_address
ON employees(normalized_address);

CREATE INDEX idx_employees_has_pending_conflicts
ON employees(has_pending_conflicts);
```

Reglas:

1. `passport` es unique.
2. `normalized_fullname` no es unique.
3. `normalized_address` no es unique.
4. `source_ids` es append-only.
5. `source_timestamps` guarda timestamps de origen por dominio/campo para decisiones de recencia.
6. `has_pending_conflicts` permite filtrar empleados con conflictos manuales pendientes.

## 6.2 PostgreSQL — Tabla `data_conflicts`

```sql
CREATE TABLE data_conflicts (
    id                  SERIAL PRIMARY KEY,
    employee_id         INTEGER REFERENCES employees(id),
    field_name          VARCHAR(100) NOT NULL,
    old_value           TEXT,
    new_value           TEXT,
    source_mongo_id     VARCHAR(50),
    source_domain       VARCHAR(50),
    status              VARCHAR(50) DEFAULT 'pending',
    resolution          VARCHAR(50),
    resolved_by         VARCHAR(100),
    resolved_at         TIMESTAMP,
    resolution_history  JSONB DEFAULT '[]',
    created_at          TIMESTAMP DEFAULT NOW()
);
```

Estados permitidos:

| status     | Descripción                            |
| ---------- | -------------------------------------- |
| `pending`  | Conflicto esperando decisión humana    |
| `approved` | HR aprobó aplicar el nuevo valor       |
| `ignored`  | HR decidió mantener el valor existente |

## 6.3 MongoDB — Documento `raw_messages`

```json
{
  "_id": "ObjectId(...) ",
  "payload": {},
  "topic": "probando",
  "partition": 0,
  "offset": 123,

  "domain": "personal",
  "processing_status": "raw",
  "orphan_type": null,
  "orphan_reason": null,

  "identity_key_used": null,
  "identity_value": null,
  "normalized_passport": null,
  "normalized_fullname": null,
  "normalized_address": null,

  "validation_status": null,
  "error_code": null,
  "error_details": null,

  "pg_record_id": null,
  "retry_count": 0,

  "processed_at": null,
  "created_at": "2026-05-05T10:00:00Z"
}
```

Reglas:

1. `payload` conserva el raw original.
2. Los campos normalizados se agregan para búsqueda y matching.
3. `processing_status` refleja el estado actual de procesamiento.
4. `retry_count` es informativo para reprocessing manual.
5. `error_details` debe contener el motivo exacto de validación o fallo técnico.

## 6.4 MongoDB — Índices obligatorios

```javascript
db.raw_messages.createIndex(
  { topic: 1, partition: 1, offset: 1 },
  { unique: true }
)

// Look-back por fullname
db.raw_messages.createIndex({
  processing_status: 1,
  orphan_type: 1,
  normalized_fullname: 1,
  domain: 1
})

// Look-back por address
db.raw_messages.createIndex({
  processing_status: 1,
  orphan_type: 1,
  normalized_address: 1,
  domain: 1
})

// Cleanup de pending antiguo
db.raw_messages.createIndex({
  processing_status: 1,
  created_at: 1
})

// Reprocessing manual
db.raw_messages.createIndex({
  processing_status: 1,
  retry_count: 1,
  created_at: 1
})
```

## 6.5 JSONB fill conditions

| Columna             | Condición de relleno                                              | Si no se cumple       |
| ------------------- | ----------------------------------------------------------------- | --------------------- |
| `personal_data`     | `passport` válido                                                 | NULL                  |
| `bank_data`         | `passport` válido + Pydantic valid                                | NULL o conflict       |
| `location_data`     | `normalized_fullname` apunta a exactamente 1 employee             | soft_orphan           |
| `professional_data` | `normalized_fullname` apunta a exactamente 1 employee             | soft_orphan           |
| `net_data`          | `normalized_address` apunta a exactamente 1 employee con passport | soft_orphan           |
| `unmapped_data`     | Campos extra no reconocidos por Pydantic                          | `{}` si no hay extras |

## 6.6 Source IDs

`source_ids` almacena todos los MongoDB ObjectIds que contribuyeron al registro final.

Reglas:

1. Append-only.
2. No se eliminan valores.
3. No se duplican valores.
4. Permite trazabilidad PostgreSQL → MongoDB.

Ejemplo:

```json
["664f3a...", "664f3b...", "664f3c..."]
```

## 6.7 Source timestamps

`source_timestamps` almacena el timestamp de ingestión MongoDB usado para decidir recencia.

Ejemplo:

```json
{
  "personal_data": "2026-05-05T10:00:00Z",
  "location_data": "2026-05-05T10:00:02Z",
  "professional_data": "2026-05-05T10:00:03Z",
  "bank_data.iban": "2026-05-05T10:00:04Z",
  "bank_data.salary": "2026-05-05T10:00:04Z"
}
```

Regla de recencia:

```text
El criterio oficial de recencia es MongoDB.raw_messages.created_at.
```

`processing_at` no define recencia.
`updated_at` no define recencia.
Timestamps externos del payload no definen recencia.

---

# 7. Pipeline Flow

## 7.1 Flujo principal

```text
Kafka
  ↓
Consumer
  ↓
MongoDB raw_messages
  ↓
Processing / Pydantic validation
  ↓
Redis accumulator + identity lookup
  ↓
PostgreSQL batch UPSERT
  ↓
Django Admin
```

## 7.2 Responsabilidades por componente

| Componente    | Responsabilidad                                            |
| ------------- | ---------------------------------------------------------- |
| Kafka         | Entregar eventos at least once                             |
| Consumer      | Consumir mensajes y persistir raw en MongoDB               |
| MongoDB       | Preservar raw, estado, errores y fuente de reprocessing    |
| Processing    | Clasificar dominio, normalizar, validar, determinar anchor |
| Redis         | Ensamblar fragmentos calientes y aplicar TTL               |
| PostgreSQL    | Persistir datos procesados y curados                       |
| Django Admin  | Resolver conflictos y disparar reprocessing manual         |
| Grafana/Slack | Alertas operativas                                         |

## 7.3 Orden obligatorio de procesamiento

Para cada mensaje:

1. Intentar insertar en MongoDB con `(topic, partition, offset)` único.
2. Si es duplicado, registrar evento idempotente y no reprocesar.
3. Clasificar dominio.
4. Normalizar campos.
5. Validar con Pydantic.
6. Si falla validación, marcar `failed`.
7. Determinar anchor key.
8. Si no hay anchor, marcar `orphan` hard.
9. Si hay anchor sin match suficiente, cargar en Redis o marcar soft_orphan según estado.
10. Ejecutar identity chain si hay condiciones suficientes.
11. Ejecutar PostgreSQL UPSERT por micro-batch.
12. Actualizar MongoDB status.
13. Registrar log enmascarado.

---

# 8. Redis Usage & TTL

## 8.1 Propósito de Redis

Redis se usa como estado intermedio para ensamblar fragmentos antes de persistir en PostgreSQL.

Redis no es:

* Fuente de verdad.
* Fuente de reprocessing.
* Sustituto de MongoDB.
* Sustituto de PostgreSQL.
* Sistema de auditoría.

## 8.2 Redis key strategy

| Anchor disponible               | Redis key                        |
| ------------------------------- | -------------------------------- |
| `passport`                      | `passport:{normalized_passport}` |
| `fullname` sin passport         | `fullname:{normalized_fullname}` |
| `address` sin passport/fullname | `address:{normalized_address}`   |

## 8.3 Redis value mínimo

```json
{
  "mongo_id": "664f3a...",
  "domain": "location",
  "normalized_fullname": "mariagarcia",
  "normalized_address": "callemayor10",
  "payload_clean": {},
  "created_at": "2026-05-05T10:00:00Z"
}
```

## 8.4 TTL

* TTL de fragmentos incompletos: **30 minutos**.
* Al expirar TTL, Redis Keyspace Notification debe activar handler.

## 8.5 TTL expiry handler

Cuando expira una key:

1. Determinar anchor key usada.
2. Localizar `mongo_id` asociado.
3. Actualizar MongoDB:

   * `processing_status = orphan`
   * `orphan_type = soft_orphan` o `hard_orphan`
   * `orphan_reason` correspondiente
4. Escribir evento en `logs/orphans.json` con PII enmascarada.

Regla:

```text
TTL expiry no elimina el raw. Solo cambia el estado operativo del fragmento.
```

## 8.6 Confiabilidad de Redis Keyspace Notification

Redis Keyspace Notification es best-effort.

Por tanto:

```text
El sistema no puede depender únicamente del evento de expiración de Redis.
```

Debe existir un cleanup/reconciliation batch cada 1 hora.

---

# 9. Persistence Timing & Micro-batching

## 9.1 Stream processing

La limpieza, normalización, validación, Redis merge e identity lookup ocurren inmediatamente al recibir cada mensaje.

## 9.2 PostgreSQL micro-batching

La persistencia final en PostgreSQL se hace por lotes.

Condiciones de flush:

```text
Flush PostgreSQL si batch_size >= 50
OR
Flush PostgreSQL si batch_age >= 1 second
```

Reglas:

1. Si llegan 50 records antes de 1 segundo, se hace flush inmediato.
2. Si no llegan 50 records, se hace flush al cumplirse 1 segundo.
3. El batch debe preservar idempotencia de `source_ids`.
4. El batch debe aplicar conflict handling antes de modificar campos sensibles.
5. El batch debe usar `MongoDB.created_at` para recencia.

---

# 10. Transformation & Validation

## 10.1 Reglas de transformación

| Tipo            | Regla                                                                   |
| --------------- | ----------------------------------------------------------------------- |
| Strings         | `trim`, normalización de espacios, capitalización estándar para display |
| Fechas          | ISO 8601 `YYYY-MM-DD` cuando aplique                                    |
| Números         | Eliminar símbolos monetarios y convertir a integer/decimal según schema |
| Field names     | Lowercase + espacios convertidos a `_`                                  |
| Passport        | Uppercase + solo `[A-Z0-9]`                                             |
| Fullname lookup | Lowercase + sin caracteres especiales                                   |
| Address lookup  | Lowercase + sin caracteres especiales                                   |

## 10.2 Construcción de fullname

Para Personal Data:

```text
fullname = normalize_display(name + " " + lastname)
normalized_fullname = normalize_lookup(name + lastname)
```

Regla:

```text
El fullname derivado de Personal Data es el puente oficial entre passport y los dominios Location/Professional.
```

## 10.3 Pydantic validation antes de SQL

Ningún dato puede entrar en PostgreSQL sin pasar validación Pydantic.

Aplica a:

* Inserts.
* Updates.
* Reprocessing.
* Conflict candidates.
* Campos sensibles.
* Campos no sensibles.
* Fragmentos recuperados por Identity Promotion.

Si falla:

1. No se escribe en PostgreSQL.
2. No se fusiona en Redis.
3. MongoDB se actualiza con `processing_status = failed`.
4. `error_code = VALIDATION_ERROR`.
5. `error_details` contiene el motivo exacto.
6. Se registra log en `pipeline.json` con PII enmascarada.

Ejemplo:

```json
{
  "processing_status": "failed",
  "error_code": "VALIDATION_ERROR",
  "error_details": "Invalid IBAN format"
}
```

## 10.4 Schema evolution

Principio:

```text
Zero Data Loss.
```

Reglas:

1. Campos extra no reconocidos por Pydantic no generan error.
2. Campos extra se almacenan en `unmapped_data`.
3. Al guardar en `unmapped_data`, se genera log WARNING.
4. Los modelos Pydantic deben permitir extras.

Configuración obligatoria:

```python
model_config = ConfigDict(extra="allow")
```

## 10.5 Diferencia entre orphan y validation failure

| Situación                                         | Estado                    |
| ------------------------------------------------- | ------------------------- |
| Sin anchor key usable                             | `orphan`                  |
| Anchor key existe pero no hay employee compatible | `orphan`                  |
| Anchor key existe pero match ambiguo              | `orphan`                  |
| Campo obligatorio del dominio ausente             | `failed`                  |
| Formato inválido de campo obligatorio             | `failed`                  |
| IBAN inválido                                     | `failed`                  |
| Salary no convertible                             | `failed`                  |
| Campo extra desconocido                           | `unmapped_data` + WARNING |

Regla:

```text
Missing identity anchor y Pydantic validation failure son problemas distintos y no comparten status.
```

---

# 11. Deduplication & Idempotency

## 11.1 Nivel Kafka → MongoDB

Kafka puede entregar el mismo mensaje más de una vez.

MongoDB debe impedir duplicados mediante índice único:

```javascript
db.raw_messages.createIndex(
  { topic: 1, partition: 1, offset: 1 },
  { unique: true }
)
```

Si llega un duplicado:

1. No se inserta un nuevo raw document.
2. No se reprocesa el mensaje.
3. Se registra evento idempotente con `error_code = DUPLICATE_KAFKA_MESSAGE` o `details = duplicate_ignored`.
4. El pipeline continúa.

## 11.2 Nivel PostgreSQL source_ids

`source_ids` no puede contener duplicados.

UPSERT debe usar lógica DISTINCT:

```sql
source_ids = (
    SELECT jsonb_agg(DISTINCT elem)
    FROM jsonb_array_elements(employees.source_ids || EXCLUDED.source_ids) AS t(elem)
)
```

Regla:

```text
Procesar dos veces el mismo fragmento no debe cambiar el resultado final.
```

## 11.3 Nivel PostgreSQL passport

`passport` es unique.

UPSERT base:

```sql
INSERT INTO employees (passport, fullname, normalized_fullname, personal_data, source_ids)
VALUES (...)
ON CONFLICT (passport)
DO UPDATE SET
    fullname = COALESCE(EXCLUDED.fullname, employees.fullname),
    normalized_fullname = COALESCE(EXCLUDED.normalized_fullname, employees.normalized_fullname),
    source_ids = (
        SELECT jsonb_agg(DISTINCT elem)
        FROM jsonb_array_elements(employees.source_ids || EXCLUDED.source_ids) AS t(elem)
    ),
    updated_at = NOW();
```

La lógica final debe aplicar reglas de sensibilidad, NULL handling y recencia antes de actualizar cada campo.

---

# 12. Update & Merge Rules

## 12.1 NULL handling

Regla:

```text
Un valor NULL entrante nunca sobrescribe un valor existente no NULL.
```

## 12.2 Recency handling

Regla:

```text
Para campos no sensibles, el valor entrante sobrescribe el valor existente solo si MongoDB.raw_messages.created_at es igual o posterior al timestamp guardado para ese dominio/campo en source_timestamps.
```

## 12.3 Campos no sensibles

Campos no sensibles incluyen, entre otros:

* `city`
* `address`
* `telfnumber`
* `email`
* `company`
* `company_address`
* `company_telfnumber`
* `company_email`
* `job`
* `sex`

Regla:

```text
Los campos no sensibles se actualizan automáticamente con el dato más reciente validado, salvo que el valor entrante sea NULL.
```

## 12.4 Campos sensibles

Campos sensibles para conflict handling:

* `iban`
* `salary`

Regla:

```text
Solo iban y salary requieren aprobación manual cuando existe un valor previo distinto.
```

## 12.5 Passport inmutable

`passport` no se considera campo sensible editable porque es master key.

Regla:

```text
passport nunca se modifica. Un passport distinto representa un employee distinto.
```

---

# 13. Conflict Handling

## 13.1 Principio

El sistema diferencia entre frescura operativa y seguridad financiera.

| Tipo de dato        | Tratamiento                       |
| ------------------- | --------------------------------- |
| Información general | Auto-update con dato más reciente |
| `iban`              | Manual review si cambia           |
| `salary`            | Manual review si cambia           |

## 13.2 Primer insert vs update

Reglas:

1. Si el employee no existe todavía, `iban` y `salary` se insertan automáticamente tras validación Pydantic.
2. Si el employee existe pero el campo sensible está NULL, el valor entrante se guarda automáticamente tras validación.
3. Si el employee existe, el campo sensible tiene valor no NULL y llega un valor distinto no NULL, se crea conflict.
4. Si el valor entrante es igual al existente, no hay conflict.
5. Si el valor entrante es NULL, se ignora.

## 13.3 Flujo de conflict

```text
Nuevo valor sensible llega
  ↓
Pydantic validation
  ↓
Comparación contra valor existente
  ↓
Valor distinto detectado
  ↓
employees conserva valor anterior
  ↓
data_conflicts inserta nuevo registro pending
  ↓
employees.has_pending_conflicts = TRUE
  ↓
MongoDB processing_status = conflict
  ↓
Django Admin decide approve / ignore
```

## 13.4 Approve

Si HR aprueba:

1. Django Admin actualiza `employees`.
2. `data_conflicts.status = approved`.
3. `resolution = approved`.
4. `resolved_by`, `resolved_at` se completan.
5. `resolution_history` se actualiza.
6. Si no quedan conflictos pendientes para el employee, `has_pending_conflicts = FALSE`.
7. MongoDB fragment asociado pasa a `conflict_resolved`.

## 13.5 Ignore

Si HR ignora:

1. `employees` mantiene el valor anterior.
2. `data_conflicts.status = ignored`.
3. `resolution = ignored`.
4. `resolved_by`, `resolved_at` se completan.
5. `resolution_history` se actualiza.
6. Si no quedan conflictos pendientes para el employee, `has_pending_conflicts = FALSE`.
7. MongoDB fragment asociado pasa a `conflict_resolved`.

## 13.6 Resolution history

Ejemplo:

```json
{
  "resolution_history": [
    {
      "action": "approved",
      "resolved_by": "hr_admin",
      "resolved_at": "2026-05-05T11:00:00Z",
      "kept_value_masked": "ES33****5678",
      "new_value_masked": "ES21****1234"
    }
  ]
}
```

Regla:

```text
resolution_history nunca debe contener salario real ni IBAN completo en logs o vistas no autorizadas.
```

---

# 14. Status Management

## 14.1 Processing status permitidos

| processing_status   | Descripción                                                      |
| ------------------- | ---------------------------------------------------------------- |
| `raw`               | Documento guardado en MongoDB, aún no procesado                  |
| `pending`           | Fragmento cargado en Redis o esperando match                     |
| `matched`           | Fragmento fusionado correctamente en PostgreSQL                  |
| `conflict`          | Campo sensible distinto requiere revisión manual                 |
| `conflict_resolved` | HR aprobó o ignoró conflicto                                     |
| `orphan`            | Fragmento no pudo asociarse por identidad insuficiente o ambigua |
| `failed`            | Error técnico no recuperable o validación fallida                |

## 14.2 Orphan type

| orphan_type   | Descripción                                    |
| ------------- | ---------------------------------------------- |
| `hard_orphan` | Sin `passport`, `fullname` ni `address` usable |
| `soft_orphan` | Tiene bridge key, pero no puede asociarse aún  |

## 14.3 Orphan reason

| orphan_reason                  | Descripción                                            |
| ------------------------------ | ------------------------------------------------------ |
| `no_anchor_key`                | Sin passport, fullname ni address                      |
| `ttl_expired_without_passport` | TTL expiró sin que llegara master identity suficiente  |
| `no_matching_record`           | Bridge key presente pero no existe employee compatible |
| `ambiguous_fullname_match`     | Fullname coincide con 2 o más employees                |
| `ambiguous_address_match`      | Address coincide con 2 o más employees                 |

## 14.4 Error codes

| error_code                    | Descripción                                        |
| ----------------------------- | -------------------------------------------------- |
| `VALIDATION_ERROR`            | Pydantic validation falló                          |
| `DB_RETRY_EXCEEDED`           | Error DB superó 3 reintentos automáticos           |
| `DUPLICATE_KAFKA_MESSAGE`     | Mensaje Kafka duplicado por topic/partition/offset |
| `NON_RETRYABLE_CONFIG_ERROR`  | Error de credenciales o configuración              |
| `IDENTITY_COLLISION_DETECTED` | Se detectó colisión posterior de bridge key        |

## 14.5 Transiciones permitidas

```text
raw → pending → matched
raw → pending → conflict → conflict_resolved
raw → pending → orphan
raw → failed
raw → orphan
orphan → pending → matched        // reprocessing o identity promotion
failed → pending → matched        // reprocessing manual tras corrección de reglas
```

Regla importante:

```text
hard_orphan no es processing_status. Es orphan_type.
```

Forma correcta:

```json
{
  "processing_status": "orphan",
  "orphan_type": "hard_orphan",
  "orphan_reason": "no_anchor_key"
}
```

---

# 15. Error Handling & Retry

## 15.1 Principio

El pipeline nunca debe detenerse por un mensaje defectuoso.

Regla:

```text
Se prioriza integridad sobre volumen. Un mensaje fallido se marca y el pipeline continúa.
```

## 15.2 DB error retry

| Condición                       | Acción                                |
| ------------------------------- | ------------------------------------- |
| Error DB recuperable, intento 1 | Retry automático                      |
| Error DB recuperable, intento 2 | Retry automático                      |
| Error DB recuperable, intento 3 | Retry automático                      |
| Error DB después de 3 intentos  | `failed` + alerta Grafana/Slack       |
| Error non-retryable             | `failed` inmediato o raise controlado |

Estrategia:

```text
Exponential backoff.
Máximo 3 reintentos automáticos para errores DB.
```

## 15.3 Reprocessing retry

Reglas:

1. Reprocessing es manual desde Django Admin.
2. No tiene límite máximo de intentos.
3. `retry_count` es únicamente auditoría.
4. `retry_count` nunca bloquea un nuevo reprocessing.
5. Cada ejecución incrementa `retry_count`.

Regla explícita:

```text
La regla antigua de máximo retry_count = 10 queda eliminada.
```

## 15.4 Conflict resolution

Reglas:

1. Siempre manual.
2. Solo desde Django Admin.
3. Solo aplica a `iban` y `salary` cuando cambian respecto a un valor existente.
4. Hasta aprobación, `employees` conserva el valor anterior.

## 15.5 Error notification policy

Se envía alerta automática a Grafana/Slack cuando:

1. Error DB supera 3 reintentos.
2. Error non-retryable de configuración impide operar.
3. Reconciliation detecta volumen anómalo de `pending` stale.
4. Identity collisions superan umbral operativo definido por dashboard.

Toda alerta debe contener PII enmascarada.

---

# 16. Reprocessing Policy

## 16.1 Fuente

La fuente de reprocessing es siempre MongoDB.

Prohibido usar como fuente:

* `logs/orphans.json`.
* `logs/pipeline.json`.
* Redis.
* PostgreSQL processed data.

## 16.2 Trigger

Trigger actual:

```text
Manual desde Django Admin.
```

Mejora futura permitida:

```text
Scheduler automático tipo cron para reprocessing periódico.
```

La mejora futura no forma parte de la regla operativa actual.

## 16.3 Flujo de reprocessing

1. Usuario autorizado ejecuta acción en Django Admin.
2. Sistema consulta MongoDB por `processing_status in ["orphan", "failed"]`.
3. Incrementa `retry_count`.
4. Aplica reglas actuales de normalización.
5. Aplica Pydantic validation actual.
6. Reconstruye identity chain.
7. Agrupa fragmentos en memoria por employee candidate/passport cuando sea posible.
8. Ejecuta batch UPSERT en PostgreSQL.
9. Actualiza MongoDB status.
10. Registra logs enmascarados.

## 16.4 Agrupación en memoria

Regla:

```text
Reprocessing no debe hacer un UPSERT SQL por cada fragmento si varios fragmentos pertenecen al mismo employee candidate.
```

Debe agrupar:

```text
passport → employee candidate → merged payload → single UPSERT
```

Beneficios obligatorios:

* Menos I/O SQL.
* Menos actualizaciones de `source_ids`.
* Menos riesgo de estados intermedios inconsistentes.

## 16.5 Reprocessing y validation

Si un fragmento falla Pydantic durante reprocessing:

1. Permanece o pasa a `failed`.
2. `error_code = VALIDATION_ERROR`.
3. `error_details` se actualiza con el nuevo error.
4. No se escribe en PostgreSQL.

---

# 17. Cleanup & Reconciliation

## 17.1 Objetivo

Reconciliation corrige inconsistencias causadas por:

* Redis Keyspace Notification perdida.
* Caídas del subscriber de Redis.
* Fallo al actualizar MongoDB después de UPSERT exitoso.
* Fragmentos `pending` obsoletos.
* Estados desalineados entre MongoDB y PostgreSQL.

## 17.2 Frecuencia

```text
Cada 1 hora.
```

## 17.3 Cleanup de pending stale

Consulta obligatoria:

```javascript
db.raw_messages.find({
  processing_status: "pending",
  created_at: { $lt: new Date(Date.now() - 60 * 60 * 1000) }
})
```

Acción:

| Condición                           | Resultado                                                                                           |
| ----------------------------------- | --------------------------------------------------------------------------------------------------- |
| Sin anchor key                      | `orphan_type = hard_orphan`, `orphan_reason = no_anchor_key`                                        |
| Con fullname/address pero sin match | `orphan_type = soft_orphan`, `orphan_reason = ttl_expired_without_passport` o `no_matching_record`  |
| Match ambiguo                       | `orphan_type = soft_orphan`, `orphan_reason = ambiguous_fullname_match` o `ambiguous_address_match` |

## 17.4 Cross-store reconciliation

Caso problemático:

```text
PostgreSQL UPSERT exitoso
MongoDB status update falló
```

Regla:

```text
Si un mongo_id aparece en employees.source_ids, MongoDB debe reflejar processing_status = matched, salvo que exista conflict pendiente asociado.
```

Pseudocódigo:

```python
for employee in employees:
    for mongo_id in employee.source_ids:
        raw = mongo.raw_messages.find_one({"_id": mongo_id})
        if raw.processing_status in ["pending", "orphan", "failed"]:
            if mongo_id_confirmed_in_postgres_source_ids(employee.id, mongo_id):
                mongo.raw_messages.update_one(
                    {"_id": mongo_id},
                    {"$set": {
                        "processing_status": "matched",
                        "pg_record_id": employee.id,
                        "processed_at": now()
                    }}
                )
```

Limitación:

```text
Un failed solo puede recuperarse automáticamente a matched si su mongo_id ya está confirmado en PostgreSQL source_ids.
```

## 17.5 Reconciliation logging

Cada ejecución debe registrar:

* Número de pending stale encontrados.
* Número de orphans generados.
* Número de Mongo statuses reparados desde PostgreSQL.
* Número de conflictos detectados.
* Duración total.
* Errores.

PII siempre enmascarada.

---

# 18. Privacy & Security

## 18.1 Principio PII

PII puede existir en claro únicamente en almacenes persistentes autorizados:

1. MongoDB `raw_messages`, porque preserva raw original.
2. PostgreSQL, porque es la fuente de verdad procesada.

PII puede existir temporalmente en Redis durante TTL operativo.

PII nunca puede aparecer en claro en:

* Logs.
* Grafana.
* Slack alerts.
* Consola.
* Error messages.
* Monitoring labels.
* Métricas Prometheus.

## 18.2 Campos sensibles

| Campo      | Sensibilidad   | Regla                                             |
| ---------- | -------------- | ------------------------------------------------- |
| `passport` | Identificativo | Claro solo en MongoDB/PostgreSQL/Redis operativo  |
| `iban`     | Financiero     | Claro solo en MongoDB/PostgreSQL/Redis operativo  |
| `salary`   | Financiero     | Claro solo en MongoDB/PostgreSQL/Redis operativo  |
| `email`    | Personal       | Enmascarado en logs                               |
| `fullname` | Personal       | Enmascarado en orphans/logs si identifica persona |

## 18.3 Masking rules

| Campo    | Patrón                                    | Ejemplo            |
| -------- | ----------------------------------------- | ------------------ |
| passport | `PAS****{últimos 2}`                      | `PAS****78`        |
| iban     | `{4 primeros}****{4 últimos}`             | `ES21****1234`     |
| email    | `{primera letra}***@{dominio}`            | `p***@gmail.com`   |
| salary   | `[SALARY_PRESENT]`                        | `[SALARY_PRESENT]` |
| fullname | `{primera letra}*** {primera letra}*****` | `m*** g*****`      |
| address  | `{primer token}***`                       | `calle***`         |

Regla:

```text
Nunca se registra payload completo si contiene PII sin máscara.
```

## 18.4 Standardized masking utility

Debe existir utilidad centralizada en:

```text
core/utils.py
```

Reglas:

1. Usar solo `*` para masking.
2. No duplicar lógica de masking en módulos distintos.
3. Todo logger debe invocar esta utilidad antes de escribir eventos.
4. Tests unitarios deben cubrir passport, IBAN, email, salary, fullname y address.

---

# 19. Observability & Logging

## 19.1 Logging framework

Se usa Loguru con JSON estructurado.

Configuración obligatoria:

```python
logger.add(
    "logs/pipeline.json",
    serialize=True,
    level="INFO",
    rotation="100 MB",
    retention="3 years",
    compression=None
)

logger.add(
    "logs/orphans.json",
    serialize=True,
    level="WARNING",
    rotation="100 MB",
    retention="3 years",
    compression=None,
    filter=lambda record: record["extra"].get("type") == "orphan"
)
```

## 19.2 pipeline.json structure

```json
{
  "mongo_id": "664f3a...",
  "entity_id": "PAS****78",
  "domain": "personal",
  "processing_status": "matched",
  "success": true,
  "error_code": null,
  "details": "upsert_success",
  "timestamp": "2026-05-05T10:00:00Z"
}
```

## 19.3 orphans.json structure

```json
{
  "mongo_id": "664f3a...",
  "orphan_type": "soft_orphan",
  "orphan_reason": "ambiguous_fullname_match",
  "identity_key_used": "fullname",
  "identity_value_masked": "m*** g*****",
  "timestamp": "2026-05-05T10:30:00Z"
}
```

## 19.4 WARNING logs obligatorios

Se debe generar WARNING cuando:

1. Se guarda `unmapped_data`.
2. Se detecta `ambiguous_fullname_match`.
3. Se detecta `ambiguous_address_match`.
4. Se detecta `IDENTITY_COLLISION_DETECTED`.
5. Redis TTL notification fue compensada por reconciliation.
6. Reprocessing falla por validation.

## 19.5 Log retention

| Parámetro   | Valor  |
| ----------- | ------ |
| rotation    | 100 MB |
| retention   | 3 años |
| compression | None   |

Regla:

```text
La trazabilidad no depende de continuidad de archivo log. Depende de mongo_id y source_ids.
```

## 19.6 Prometheus: servidor de métricas en el pipeline

### 19.6.1 Objetivo

El servidor de métricas de Prometheus está **integrado en el proceso del pipeline de datos** (no como servicio obligatorio separado del ingestor). Permite supervisar en tiempo real indicadores operativos (volumen de trabajo, resolución de identidad, reconciliación, reprocesos) mientras el consumidor Kafka y las escrituras a almacenes están en ejecución.

### 19.6.2 Punto de entrada y ciclo de vida

1. El arranque del exportador ocurre desde el punto de entrada del pipeline (`pipeline/main.py`), en un **hilo daemon no bloqueante**, de modo que el bucle principal de ingestión sigue activo.
2. La función `start_metrics_server()` definida en `pipeline/processor.py` invoca `prometheus_client.start_http_server` y expone el endpoint estándar **`/metrics`** en el puerto configurado.
3. El servidor de métricas puede desactivarse explícitamente con la opción CLI `--no-metrics` cuando no se desee exponer el puerto (entornos restringidos, conflictos de puerto con otros servicios).

### 19.6.3 Puerto y variables

* **Puerto por defecto:** `8001` (configurable mediante variable de entorno `METRICS_PORT` o argumento `--metrics-port` en `pipeline/main.py`; se eligió **8001** para no colisionar con Django u otras apps en **8000**).
* **Verificación manual:** con el pipeline en ejecución, las series expuestas deben ser accesibles vía HTTP en `http://<host>:<puerto>/metrics` (ejemplo local: `http://localhost:8001/metrics` si el puerto es el por defecto).
* **Coherencia con scraping:** el fichero `monitoring/prometheus.yml` debe declarar como `static_configs.targets` el host y puerto donde el proceso del pipeline escucha (en Docker Compose típico: `pipeline:8001`; en ejecución en host frente a Prometheus en contenedor: p. ej. `host.docker.internal:<METRICS_PORT>`).

### 19.6.4 Métricas instrumentadas (nombres canónicos)

Las series son **contadores Prometheus** (`_total`); no sustituyen logs estructurados ni MongoDB. Los nombres canónicos incluidos en el código del pipeline incluyen, entre otros:

| Métrica (nombre)                                   | Significado operativo breve                                      |
| -------------------------------------------------- | ---------------------------------------------------------------- |
| `messages_processed_total`                         | Mensajes procesados por el pipeline                              |
| `identity_resolution_success_total`                | Resoluciones de identidad exitosas (contador, no «tasa» derivada) |
| `reconciliation_runs_total`                          | Ejecuciones del job de reconciliación                            |
| `reconciliation_stale_pending_promoted_total`      | Promociones de `pending` stale a huérfano u otro estado acordado |
| `reconciliation_cross_store_repaired_total`        | Reparaciones de estado Mongo frente a `source_ids` en PostgreSQL |
| `reprocess_batches_total`                          | Lotes de reprocesamiento manual ejecutados                       |

Regla de nomenclatura:

```text
«Tasa de éxito» u otros KPIs compuestos se obtienen en Prometheus o Grafana mediante funciones sobre contadores (p. ej. rate/increase), no sustituyendo el nombre del contador en código.
```

### 19.6.5 Privacidad y etiquetas

1. **Prohibido** incluir PII cruda (passport, IBAN completo, email completo, salary, payload Kafka, `mongo_id` si se considera identificativo en el despliegue) en **nombres de métricas, etiquetas (`labels`) o valores de etiqueta**.
2. Las métricas del pipeline deben limitarse a agregados operativos seguros (conteos, dominios ya clasificados sin contenido sensible, códigos de error genéricos no vinculantes).
3. Cualquier ampliación de instrumentación debe revisarse contra la utilidad de masking centralizada (`core/utils.py`) y contra la política de no exponer PII en observabilidad (véase la sección 18 — Privacy & Security).

### 19.6.6 Alcance

Prometheus recoge series del endpoint `/metrics` del pipeline; **no** es fuente de verdad de datos de empleados ni sustituye PostgreSQL, MongoDB ni Django Admin para auditoría de negocio.

---

## 19.7 Grafana: principios de uso

### 19.7.1 Rol

Grafana es la capa de **visualización y alertas** sobre series temporales (p. ej. almacenadas por Prometheus u otro backend compatible). Complementa logs estructurados y el estado en bases de datos; **no** es fuente de verdad ni canal de reprocessing.

### 19.7.2 Contenido de dashboards

1. Paneles y leyendas deben basarse en métricas y dimensiones **no identificantes** (sin PII en títulos dinámicos alimentados por payloads).
2. Variables de dashboard no deben cargarse desde payloads raw ni desde campos PostgreSQL/MongoDB que contengan datos personales sin anonimización previa acordada.
3. KPIs compuestos (tasas, ratios, SLOs) se calculan en la capa de consulta (PromQL u otra) a partir de contadores y histogramas seguros.

### 19.7.3 Alertas

1. Las alertas operativas (caída del scrape, colas, errores de infraestructura, picos de `failed`/`orphan` agregados) son apropiadas en Grafana/Slack u otros canales **siempre que el mensaje de alerta no incluya PII**.
2. Las alertas **no** deben disparar acciones automáticas que modifiquen identidad, merges, conflictos sensibles ni datos en PostgreSQL sin el flujo humano o las reglas explícitas ya definidas en este documento.

### 19.7.4 Trazabilidad

Para investigación de incidente de negocio (¿qué mensaje?, ¿qué empleado?) la trazabilidad sigue siendo **MongoDB** (`mongo_id`, estado) y **PostgreSQL** (`source_ids`); Grafana aporta contexto agregado temporal, no sustituye esas consultas.

---

# 20. Source of Truth

## 20.1 PostgreSQL

PostgreSQL es la fuente de verdad para datos procesados y consultables.

## 20.2 MongoDB

MongoDB es la fuente de verdad para raw original y reprocessing.

## 20.3 Redis

Redis es estado temporal de ensamblaje.

## 20.4 Logs

Logs son auditoría operativa, no fuente de verdad.

## 20.5 Observabilidad (Prometheus / Grafana) frente a verdad de negocio

Prometheus almacena o expone **series temporales derivadas del endpoint `/metrics` del pipeline** (véase 19.6). Grafana **visualiza y alerta** sobre esas u otras series compatibles (véase 19.7). Ninguno de los dos contiene el perfil curado del empleado ni el mensaje raw; para eso siguen mandando PostgreSQL y MongoDB.

Matriz:

| Pregunta                                | Fuente oficial                    |
| --------------------------------------- | --------------------------------- |
| ¿Cuál fue el payload original?          | MongoDB                           |
| ¿Cuál es el perfil actual del empleado? | PostgreSQL                        |
| ¿Qué fragmentos forman este employee?   | PostgreSQL `source_ids` + MongoDB |
| ¿Qué falló durante procesamiento?       | MongoDB `error_details` + logs    |
| ¿Qué se puede reprocesar?               | MongoDB                           |
| ¿Cuál es el volumen / salud operativa del pipeline (conteos, reconciliación, reprocesos)? | Prometheus (series del exportador; agregados sin PII en etiquetas) |
| ¿Qué vio Grafana?                       | Paneles y consultas sobre métricas ya agregadas; logs solo si el panel está cableado a fuentes enmascaradas (19.1). **No** constituye prueba de identidad ni de payload. |
| ¿Hay alerta de caída o degradación operativa? | Grafana (y/o Prometheus Alertmanager, según despliegue) sobre señales agregadas; el detalle causal sigue en MongoDB + logs |

---

# 21. Known Limitations

## 21.1 Fullname collision

El sistema no puede resolver de forma segura dos empleados con el mismo `normalized_fullname` si los fragmentos entrantes solo contienen fullname.

Regla:

```text
Si normalized_fullname corresponde a más de un employee, el sistema no ejecuta merge automático.
```

Resultado:

```json
{
  "processing_status": "orphan",
  "orphan_type": "soft_orphan",
  "orphan_reason": "ambiguous_fullname_match"
}
```

Motivo:

```text
El productor no entrega un person_id común en todos los dominios.
```

## 21.2 Address collision

El sistema no puede resolver de forma segura dos empleados con el mismo `normalized_address` si Net Data solo contiene address.

Regla:

```text
Si normalized_address corresponde a más de un employee, Net Data no se fusiona.
```

Resultado:

```json
{
  "processing_status": "orphan",
  "orphan_type": "soft_orphan",
  "orphan_reason": "ambiguous_address_match"
}
```

## 21.3 Net Data structural limitation

Net Data no contiene `passport` ni `fullname`.

Por tanto:

1. Net Data nunca crea employees.
2. Net Data nunca se une directamente a passport.
3. Net Data nunca se une directamente a fullname.
4. Net Data solo puede entrar por address ya asociado a location_data de un employee.

## 21.4 Baja tasa de registros completos

La tasa de empleados con todos los JSONB rellenos puede ser estructuralmente baja.

Esto es aceptado.

Regla:

```text
No se aumenta la tasa de completitud sacrificando integridad de identidad.
```

## 21.5 Causa raíz externa

La causa raíz de muchos orphans es la ausencia de un identificador común en todos los dominios.

Solución real upstream:

```text
Añadir person_id común en Kafka producer.
```

El pipeline no debe simular `person_id` mediante inferencias inseguras.

---

# 22. Future Improvements

Estas mejoras son permitidas pero no obligatorias para la versión actual.

| Mejora                           | Descripción                                                     |
| -------------------------------- | --------------------------------------------------------------- |
| Scheduler de reprocessing        | Ejecutar reprocessing periódico automático sobre orphans/failed |
| person_id upstream               | Añadir identificador común a todos los dominios                 |
| Dashboard de identity collisions | Visualizar ambiguous_fullname/address en Django Admin           |
| Métricas avanzadas               | Medir orphan rate, conflict rate, promotion success rate        |
| Data quality reports             | Reportes periódicos de validation errors                        |

Regla:

```text
Ninguna mejora futura puede relajar las reglas de identidad de v4.0.
```

---

# 23. Implementation Checklist

## 23.1 Obligatorio antes de producción

* [ ] Índice único MongoDB `(topic, partition, offset)`.
* [ ] Índices MongoDB para `normalized_fullname` y `normalized_address`.
* [ ] Índice MongoDB para cleanup de `pending` por `created_at`.
* [ ] PostgreSQL `passport UNIQUE NOT NULL`.
* [ ] PostgreSQL índices de `normalized_fullname` y `normalized_address` no únicos.
* [ ] Campo `has_pending_conflicts` en employees.
* [ ] Campo `source_timestamps` en employees.
* [ ] Lógica DISTINCT para `source_ids`.
* [ ] Pydantic validation antes de SQL.
* [ ] Pydantic `extra="allow"`.
* [ ] Masking utility centralizada en `core/utils.py`.
* [ ] Redis TTL 30 minutos.
* [ ] Redis Keyspace Notification handler.
* [ ] Cleanup/Reconciliation cada 1 hora.
* [ ] PostgreSQL flush por `batch_size >= 50 OR batch_age >= 1 second`.
* [ ] Django Admin para conflict resolution.
* [ ] Alertas Grafana/Slack tras 3 DB retries.
* [ ] Tests unitarios para identity chain.
* [ ] Tests unitarios para ambiguity rules.
* [ ] Tests unitarios para idempotency.
* [ ] Tests unitarios para masking.
* [ ] Tests unitarios para validation failure.

## 23.2 Tests mínimos obligatorios

| Test                                     | Resultado esperado                    |
| ---------------------------------------- | ------------------------------------- |
| Mismo Kafka offset dos veces             | Segundo mensaje ignorado              |
| Mismo source_id dos veces                | `source_ids` sin duplicado            |
| Personal con passport                    | Employee creado                       |
| Bank con passport                        | Employee creado o actualizado         |
| Location con fullname único              | Merge exitoso                         |
| Location con fullname inexistente        | soft_orphan                           |
| Location con fullname ambiguo            | ambiguous_fullname_match              |
| Net con address único                    | Merge exitoso                         |
| Net con address inexistente              | soft_orphan                           |
| Net con address ambiguo                  | ambiguous_address_match               |
| IBAN nuevo en insert                     | Guardado automático                   |
| IBAN distinto en update                  | data_conflicts pending                |
| Salary inválido                          | failed VALIDATION_ERROR               |
| Redis TTL perdido                        | Reconciliation lo convierte en orphan |
| PostgreSQL UPSERT ok + Mongo update fail | Reconciliation repara Mongo status    |

---

# 24. Reglas Importantes

1. Todas las decisiones deben ser claras.
2. No se permiten respuestas ambiguas.
3. No se permite fuzzy matching.
4. No se permite saltar la cadena `Passport → Fullname → Address → Net Data`.
5. `fullname` y `address` son bridge keys, no identities únicas.
6. Un match bridge solo permite merge si apunta a exactamente un employee.
7. PostgreSQL es la fuente de verdad processed.
8. MongoDB es la fuente de raw y reprocessing.
9. Redis es temporal.
10. Logs son auditoría, no fuente de verdad.
11. Si un fragmento supera el umbral operativo de `pending`, la reconciliación debe promoverlo en MongoDB a `orphan` con `orphan_type` y `orphan_reason` explícitos; `logs/orphans.json` refleja esa decisión pero no la reemplaza.
12. Pydantic validation es obligatoria antes de SQL.
13. Los datos sensibles solo cambian automáticamente en primer insert o si el campo previo está vacío.
14. Cambios de `iban` y `salary` requieren aprobación humana.
15. `retry_count` de reprocessing no tiene máximo.
16. DB retry automático tiene máximo 3 intentos.
17. Un dato ausente es aceptable.
18. Un dato incorrectamente unido a otra persona es inaceptable.

---

# 25. Advertencia Legal y Técnica

Este documento define las reglas obligatorias de procesamiento, identidad, validación, persistencia y auditoría del sistema HR Insights.

Todo desarrollador que implemente, modifique o revise este pipeline debe cumplir estrictamente estas reglas.

Advertencias:

1. Saltar la cadena de identidad puede provocar asignación incorrecta de datos personales, bancarios o salariales.
2. Usar fuzzy matching puede producir errores legales graves en contexto RRHH.
3. Registrar PII sin máscara en logs, métricas o alertas viola la política de privacidad del sistema.
4. Persistir datos sin validación Pydantic compromete la integridad del almacén processed.
5. Modificar `iban` o `salary` sin aprobación humana rompe el principio Human-in-the-loop.
6. Eliminar raw data de MongoDB rompe la capacidad de reprocessing y auditoría.
7. Ignorar idempotency puede generar duplicados, inconsistencias y falsas trazabilidades.
8. Usar Redis como fuente de verdad es técnicamente incorrecto.
9. Usar logs como fuente de reprocessing es técnicamente incorrecto.
10. Resolver ambigüedad de fullname/address mediante inferencia automática está prohibido.

Responsabilidad técnica:

```text
El desarrollador es responsable de preservar la integridad de identidad, la privacidad de PII, la trazabilidad de source_ids y la separación correcta entre raw, intermediate y processed data.
```

Regla final:

```text
Si una implementación contradice este DPPR v4.0, la implementación es incorrecta aunque funcione técnicamente.
```

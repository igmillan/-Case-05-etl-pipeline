# MANUAL TÉCNICO — Case 05: Automated ETL Pipeline
## Apple Product Signals Unification

**Author:** Israel Gómez Millán · igm4487@gmail.com · [linkedin.com/in/igm4487](https://linkedin.com/in/igm4487)  
**Versión:** 1.0 · **Fecha:** 2024  
**Stack:** Python 3.9+ · SQLite3 · pandas · pyarrow · matplotlib · seaborn

---

## Propósito de este documento

Este manual explica **cada comando, cada función y cada decisión técnica** del pipeline ETL en detalle. Está dirigido a:

- Revisores técnicos que evalúan la profundidad del conocimiento
- Colaboradores que necesitan extender o adaptar el pipeline
- Referencia personal para futuras implementaciones similares

El documento sigue el mismo orden de ejecución que el notebook: Setup → Generación → Extracción → Transformación → Carga → Validación.

---

## Índice

1. [Estructura del repositorio](#1-estructura-del-repositorio)
2. [Setup y dependencias](#2-setup-y-dependencias)
3. [Generación de datos — generate_data.py](#3-generación-de-datos)
4. [Capa SQL — Extracción avanzada](#4-capa-sql--extracción-avanzada)
   - 4.1 [01_extract_app_store.sql — CTEs y deduplicación](#41-app-store-ctes-y-deduplicación)
   - 4.2 [02_extract_streaming.sql — Window functions](#42-streaming-window-functions)
   - 4.3 [03_extract_billing.sql — Subqueries correlacionadas](#43-billing-subqueries-correlacionadas)
5. [Capa Python — ETLPipeline class](#5-capa-python--etlpipeline-class)
   - 5.1 [Constructor e inicialización](#51-constructor-e-inicialización)
   - 5.2 [Sistema de logging](#52-sistema-de-logging)
   - 5.3 [Stage 1: extract()](#53-stage-1-extract)
   - 5.4 [Stage 2: transform()](#54-stage-2-transform)
   - 5.5 [Stage 3: load()](#55-stage-3-load)
   - 5.6 [Stage 4: validate()](#56-stage-4-validate)
   - 5.7 [Orquestador: run()](#57-orquestador-run)
6. [Ejecución end-to-end](#6-ejecución-end-to-end)
7. [Interpretación de outputs](#7-interpretación-de-outputs)
8. [Gobierno y estándares](#8-gobierno-y-estándares)
9. [Troubleshooting](#9-troubleshooting)

---

## 1. Estructura del repositorio

```
case-05-etl-pipeline/
├── case_05_etl_pipeline.ipynb   ← Notebook principal (punto de entrada)
├── etl_pipeline.py              ← Clase ETLPipeline (orquestador)
├── generate_data.py             ← Generador de datos sintéticos
├── sql/
│   ├── 01_extract_app_store.sql ← Query: App Store events
│   ├── 02_extract_streaming.sql ← Query: Streaming sessions
│   └── 03_extract_billing.sql   ← Query: Subscription billing
├── output/                      ← Generado en runtime (gitignored)
├── logs/                        ← Generado en runtime (gitignored)
├── data/                        ← Generado en runtime (gitignored)
├── business_case/
│   └── BUSINESS_CASE.pdf
├── README.md
├── requirements.txt
├── .gitignore
└── MANUAL_TECNICO.md            ← Este documento
```

**Por qué `data/` es gitignored:**  
Los datasets nunca se suben al repositorio. Esto mantiene el repo ligero y garantiza reproducibilidad: cualquier colaborador puede regenerar los datos exactos ejecutando `python generate_data.py --seed 42`.

---

## 2. Setup y dependencias

### 2.1 Instalación

```bash
# Clonar el repositorio
git clone https://github.com/igm4487/case-05-etl-pipeline.git
cd case-05-etl-pipeline

# Crear entorno virtual (recomendado)
python -m venv .venv
source .venv/bin/activate        # macOS / Linux
.venv\Scripts\activate           # Windows

# Instalar dependencias
pip install -r requirements.txt
```

**Qué hace cada comando:**

| Comando | Propósito |
|---|---|
| `python -m venv .venv` | Crea un entorno virtual aislado en la carpeta `.venv/` |
| `source .venv/bin/activate` | Activa el entorno — el shell usará el Python del `.venv` |
| `pip install -r requirements.txt` | Instala todas las dependencias en las versiones pinadas |

### 2.2 Dependencias y por qué cada una

| Librería | Versión mínima | Uso en este proyecto |
|---|---|---|
| `pandas` | 2.0.0 | DataFrames, agregaciones, merge multi-source |
| `numpy` | 1.24.0 | Generación aleatoria, operaciones vectorizadas, percentiles |
| `pyarrow` | 12.0.0 | Motor para escribir/leer archivos Parquet |
| `matplotlib` | 3.7.0 | Visualizaciones base (histogramas, barras, scatter) |
| `seaborn` | 0.12.0 | Heatmaps y estilos sobre matplotlib |
| `sqlite3` | stdlib | Conexión a la base de datos SQLite (sin instalación) |
| `pathlib` | stdlib | Manejo de rutas multiplataforma (Path objects) |
| `logging` | stdlib | Sistema de logs estructurados por etapa |
| `argparse` | stdlib | CLI para `generate_data.py` (`--n`, `--seed`) |

### 2.3 Verificar instalación

```bash
python -c "import pandas, numpy, pyarrow, matplotlib, seaborn; print('All OK')"
```

---

## 3. Generación de datos

### 3.1 Uso básico

```bash
# Versión reducida (notebook)
python generate_data.py --n 10000

# Versión completa (local / Colab)
python generate_data.py

# Con semilla personalizada
python generate_data.py --n 50000 --seed 123
```

**Flags disponibles:**

| Flag | Tipo | Default | Descripción |
|---|---|---|---|
| `--n` | `int` | 500,000 | Total de registros a generar entre las tres fuentes |
| `--seed` | `int` | 42 | Semilla global para reproducibilidad |

### 3.2 Distribución proporcional de registros

```python
n_a = int(args.n * 0.50)   # App Store: 50% del total
n_b = int(args.n * 0.35)   # Streaming: 35% del total
n_c = args.n - n_a - n_b   # Billing: 15% restante
```

**Por qué esta distribución:**  
Refleja la realidad operativa — eventos transaccionales (App Store) ocurren más frecuentemente que sesiones de streaming, y mucho más que ciclos de facturación mensual.

### 3.3 Función `random_dates()`

```python
def random_dates(start, end, n):
    delta_seconds = int((end - start).total_seconds())
    offsets = np.random.randint(0, delta_seconds, size=n)
    return pd.Series([start + timedelta(seconds=int(s)) for s in offsets])
```

**Línea por línea:**

| Línea | Qué hace |
|---|---|
| `delta_seconds` | Calcula el rango total del período en segundos |
| `np.random.randint(0, delta_seconds, size=n)` | Genera `n` offsets aleatorios dentro del rango |
| `start + timedelta(seconds=int(s))` | Convierte cada offset a un datetime absoluto |

**Por qué `timedelta` y no `pd.date_range`:**  
`pd.date_range` genera fechas a intervalos regulares. `timedelta` con offsets aleatorios produce distribución uniforme — más realista para eventos de usuario.

### 3.4 Función `inject_nulls()`

```python
def inject_nulls(df, columns, rate=0.02):
    df = df.copy()                                          # No mutamos el original
    n_nulls = int(len(df) * rate)                          # Cuántos nulos inyectar
    for col in columns:
        null_indices = np.random.choice(df.index, size=n_nulls, replace=False)
        df.loc[null_indices, col] = np.nan                 # Inyección
    return df
```

**Por qué `replace=False`:**  
Sin reemplazo garantiza que cada fila recibe como máximo un nulo por columna — más realista que nulos repetidos en las mismas filas.

**Por qué `df.copy()`:**  
Patrón defensivo — evita mutaciones accidentales del DataFrame original en el caller.

### 3.5 Función `inject_anomalies()`

```python
def inject_anomalies(df, column, rate=0.01, multiplier=10.0):
    n_anomalies = int(len(df) * rate)
    anomaly_indices = np.random.choice(df.index, size=n_anomalies, replace=False)
    df.loc[anomaly_indices, column] = df.loc[anomaly_indices, column] * multiplier
    return df
```

**Tipos de anomalías por fuente:**

| Fuente | Columna | Multiplicador | Tipo de error simulado |
|---|---|---|---|
| App Store | `revenue_usd` | 15x | Purchase processing error |
| Streaming | `duration_seconds` | 20x | Sensor/timer overflow |
| Billing | `billing_amount_usd` | -1x | Payment system sign inversion |

### 3.6 Outputs generados

```
data/
├── app_store_events.csv       # Source A — transaccional
├── streaming_sessions.csv     # Source B — comportamiento
├── subscription_billing.csv   # Source C — financiero
└── apple_signals.db           # SQLite con las 3 tablas
```

**Por qué SQLite y también CSV:**  
SQLite permite ejecutar SQL avanzado (CTEs, window functions) directamente en Python sin levantar un servidor de base de datos. Los CSV sirven como backup y para inspección manual.

---

## 4. Capa SQL — Extracción avanzada

### Principio de diseño

El SQL hace el trabajo de limpieza y enriquecimiento que puede hacer eficientemente en la capa de datos, antes de que Python lo reciba. Esto sigue el principio **"push logic close to the data"** — las operaciones de filtrado, casting y deduplicación son mucho más rápidas en SQL que en pandas cuando los datasets son grandes.

### Cómo se ejecutan los SQL files

```python
def _load_sql(self, filename):
    path = self.sql_dir / filename       # Construye ruta: sql/01_extract_app_store.sql
    with open(path, 'r', encoding='utf-8') as f:
        return f.read()                  # Lee el archivo completo como string

def _execute_sql(self, query):
    conn = sqlite3.connect(self.db_path) # Abre conexión SQLite
    try:
        df = pd.read_sql_query(query, conn)  # Ejecuta y retorna DataFrame
    finally:
        conn.close()                     # Siempre cierra la conexión
    return df
```

**Por qué `try/finally`:**  
Garantiza que la conexión se cierra incluso si `pd.read_sql_query` lanza una excepción. Sin esto, conexiones abiertas pueden corromper el archivo `.db` en escrituras concurrentes.

---

### 4.1 App Store — CTEs y deduplicación

**Archivo:** `sql/01_extract_app_store.sql`

#### ¿Qué es una CTE?

```sql
WITH nombre_cte AS (
    SELECT ...
)
SELECT * FROM nombre_cte;
```

Una CTE (Common Table Expression) es una subquery con nombre que existe solo durante la ejecución de la query. Permite descomponer queries complejas en pasos legibles y reutilizables — como funciones en programación.

#### Step 1 — `raw_events`: Normalización de tipos

```sql
WITH raw_events AS (
    SELECT
        event_id,
        LOWER(TRIM(event_type))    AS event_type,
        CAST(revenue_usd AS REAL)  AS revenue_usd,
        DATE(event_date)           AS event_date,
        UPPER(TRIM(country_code))  AS country_code
    FROM app_store_events
    WHERE event_id IS NOT NULL
      AND user_id  IS NOT NULL
      AND event_date IS NOT NULL
)
```

| Función SQL | Qué hace | Por qué |
|---|---|---|
| `LOWER(TRIM(...))` | Elimina espacios y convierte a minúsculas | Normaliza texto antes de joins y GROUP BY |
| `UPPER(TRIM(...))` | Elimina espacios y convierte a mayúsculas | Estándar para códigos ISO (US, MX, GB) |
| `CAST(... AS REAL)` | Convierte texto a número decimal | SQLite no tiene tipos estrictos — el cast garantiza operaciones aritméticas |
| `DATE(event_date)` | Extrae solo la fecha de un datetime | Normaliza a YYYY-MM-DD para joins por fecha |
| `WHERE ... IS NOT NULL` | Filtra registros sin campos críticos | Eliminación temprana reduce el trabajo de las CTEs siguientes |

#### Step 2 — `deduplicated`: ROW_NUMBER para deduplicación

```sql
deduplicated AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY event_id
            ORDER BY event_date ASC
        ) AS row_num
    FROM raw_events
)
```

**Cómo funciona `ROW_NUMBER() OVER (PARTITION BY)`:**

```
event_id    event_date    row_num
EVT001      2024-01-05      1      ← Primer registro — lo conservamos
EVT001      2024-01-05      2      ← Duplicado — lo descartamos
EVT002      2024-02-10      1      ← Único — lo conservamos
EVT003      2024-03-01      1      ← Único — lo conservamos
EVT003      2024-03-15      2      ← Duplicado tardío — lo descartamos
```

- `PARTITION BY event_id`: reinicia el contador para cada `event_id` distinto
- `ORDER BY event_date ASC`: el registro más antiguo recibe `row_num = 1`
- El filtro `WHERE row_num = 1` en la siguiente CTE conserva solo el primero

**Por qué `ROW_NUMBER` y no `DISTINCT`:**  
`DISTINCT` elimina duplicados exactos (todas las columnas iguales). Aquí los duplicados tienen el mismo `event_id` pero pueden diferir en otras columnas (timestamp exacto, etc.). `ROW_NUMBER` permite elegir cuál conservar con criterio de negocio.

#### Step 3 — `unique_events` y Step 4 — `enriched`

```sql
unique_events AS (
    SELECT * FROM deduplicated WHERE row_num = 1
),

enriched AS (
    SELECT
        *,
        CASE
            WHEN revenue_usd IS NULL          THEN 'unknown'
            WHEN revenue_usd = 0              THEN 'free'
            WHEN revenue_usd <= 1.99          THEN 'micro'
            WHEN revenue_usd <= 9.99          THEN 'standard'
            WHEN revenue_usd <= 49.99         THEN 'premium'
            ELSE                                   'enterprise'
        END AS revenue_tier
    FROM unique_events
)
```

**Por qué el `CASE WHEN` está en SQL y no en Python:**  
La lógica de clasificación de negocio pertenece a la capa de extracción. Si cambian los umbrales de revenue_tier, se modifica el SQL file sin tocar el código Python — separación de responsabilidades.

---

### 4.2 Streaming — Window Functions

**Archivo:** `sql/02_extract_streaming.sql`

#### Corrección de clock-skew con JULIANDAY()

```sql
CASE
    WHEN JULIANDAY(session_end) < JULIANDAY(session_start)
    THEN DATETIME(
            session_start,
            '+' || CAST(CAST(duration_seconds AS INTEGER) AS TEXT) || ' seconds'
         )
    ELSE session_end
END AS session_end
```

**`JULIANDAY()`:**  
Convierte cualquier datetime a número de días julianos (días desde el 24 noviembre 4714 BC). Esto permite comparar fechas con `<`, `>`, `=` — operaciones que no funcionan directamente en strings de fecha.

```
JULIANDAY('2024-03-15 10:00:00') = 2460384.916...
JULIANDAY('2024-03-15 09:55:00') = 2460384.913...
```

Si `session_end < session_start` (clock skew), la corrección reconstruye `session_end` sumando `duration_seconds` al `session_start`.

**El `||` en SQLite:**  
Es el operador de concatenación de strings (equivalente a `+` en Python o `CONCAT()` en MySQL):

```sql
'+' || CAST(300 AS TEXT) || ' seconds'
-- Produce: '+300 seconds'
-- Que DATETIME() interpreta como "suma 300 segundos"
```

#### LAG() — Comparación con sesión anterior

```sql
LAG(duration_seconds, 1, 0) OVER (
    PARTITION BY user_id
    ORDER BY session_start
) AS prev_session_seconds
```

| Argumento | Valor | Significado |
|---|---|---|
| `duration_seconds` | — | Columna a referenciar |
| `1` | — | Cuántas filas hacia atrás mirar |
| `0` | — | Valor default si no hay fila anterior (primera sesión del usuario) |
| `PARTITION BY user_id` | — | Cada usuario tiene su propia secuencia |
| `ORDER BY session_start` | — | Define el orden cronológico |

**Resultado práctico:**

```
user_id   session_start   duration_seconds   prev_session_seconds
USR001    2024-01-01      240                0      ← primera sesión, default=0
USR001    2024-01-03      180                240    ← sesión anterior = 240s
USR001    2024-01-07      420                180    ← sesión anterior = 180s
```

#### RANK() — Ranking de sesiones por usuario

```sql
RANK() OVER (
    PARTITION BY user_id
    ORDER BY duration_seconds DESC
) AS user_session_rank
```

**Diferencia entre RANK(), DENSE_RANK() y ROW_NUMBER():**

```
duration_seconds   RANK()   DENSE_RANK()   ROW_NUMBER()
420                  1          1              1
420                  1          1              2      ← misma duración, distintos rankings
280                  3          2              3      ← RANK salta el 2, DENSE_RANK no
180                  4          3              4
```

Aquí usamos `RANK()` porque queremos que sesiones iguales compartan el mismo rango — más justo para medir engagement relativo.

#### SUM() OVER() — Totales acumulados

```sql
SUM(duration_seconds) OVER (
    PARTITION BY user_id
    ORDER BY session_start
    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
) AS user_total_seconds
```

**`ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`:**  
Define el "frame" de la window — desde la primera fila del usuario (`UNBOUNDED PRECEDING`) hasta la fila actual (`CURRENT ROW`). El resultado es un running total que crece con cada sesión:

```
sesión 1: total = 240
sesión 2: total = 240 + 180 = 420
sesión 3: total = 420 + 420 = 840
```

---

### 4.3 Billing — Subqueries correlacionadas

**Archivo:** `sql/03_extract_billing.sql`

#### ¿Qué es una subquery correlacionada?

Una subquery correlacionada hace referencia a columnas de la query externa. Se ejecuta **una vez por cada fila** de la query externa — potencialmente costosa, pero permite cálculos muy precisos.

```sql
-- Subquery correlacionada: LTV del usuario actual
(
    SELECT ROUND(SUM(ABS(b.billing_amount_usd)), 2)
    FROM raw_billing b
    WHERE b.user_id = r.user_id      -- ← referencia a la query externa (r)
      AND b.billing_status = 'paid'
) AS user_lifetime_revenue
```

Para cada fila `r` en la query externa, la subquery busca todos los registros del mismo `user_id` en `raw_billing` y suma sus pagos. Esto calcula el LTV por usuario sin necesitar un GROUP BY explícito en la query principal.

**Cuándo usar subquery vs window function:**

| Criterio | Subquery correlacionada | Window function |
|---|---|---|
| Filtros adicionales dentro | ✓ Fácil (WHERE dentro) | ✗ Complejo |
| Performance con datasets grandes | ✗ O(n²) en peor caso | ✓ O(n log n) |
| Legibilidad | ✓ Muy clara | Moderada |

Para este caso (10K-500K filas, SQLite), la subquery es perfectamente viable y más legible.

#### ABS() — Corrección de montos negativos

```sql
ABS(COALESCE(billing_amount_usd, 0)) AS billing_amount_usd
```

| Función | Qué hace |
|---|---|
| `COALESCE(billing_amount_usd, 0)` | Si el valor es NULL, devuelve 0 |
| `ABS(...)` | Convierte negativos a positivos |

**Por qué `COALESCE` primero:**  
`ABS(NULL)` devuelve NULL en SQLite. El orden `ABS(COALESCE(...))` garantiza que los nulls se traten como 0 antes del valor absoluto.

#### Risk scoring multi-condición

```sql
CASE WHEN billing_status IN ('failed', 'pending') THEN 1 ELSE 0 END +
CASE WHEN payment_method = 'gift_card'            THEN 1 ELSE 0 END +
CASE WHEN trial = 1                               THEN 1 ELSE 0 END
AS payment_risk_score
```

**Patrón de scoring aditivo:**  
Cada condición contribuye 0 o 1 al score total. La suma produce un score 0–3 donde cada punto representa un factor de riesgo independiente. Este patrón es extensible — agregar un nuevo factor de riesgo es agregar un `CASE WHEN` más.

#### DENSE_RANK() — Ranking sin gaps

```sql
DENSE_RANK() OVER (
    ORDER BY
        COALESCE(user_lifetime_revenue, 0) DESC,
        months_subscribed DESC
) AS user_payment_rank
```

**Por qué `DENSE_RANK()` aquí en lugar de `RANK()`:**  
En el contexto de confiabilidad de pago, no queremos que el ranking tenga gaps. Si dos usuarios tienen el mismo LTV, ambos son `rank=1` y el siguiente es `rank=2` (no `rank=3` como con `RANK()`).

---

## 5. Capa Python — ETLPipeline class

### 5.1 Constructor e inicialización

```python
pipeline = ETLPipeline(
    db_path  = "data/apple_signals.db",   # Ruta a la BD SQLite
    sql_dir  = "sql/",                    # Directorio con archivos .sql
    out_dir  = "output/",                 # Destino de archivos de salida
    log_dir  = "logs/",                   # Destino de archivos de log
    n_sample = None                       # None = procesar todo; int = muestra
)
```

**Dentro del constructor:**

```python
self.run_id = datetime.now().strftime("%Y%m%d_%H%M%S")
```

`run_id` es el identificador único de esta ejecución. Formato: `20260406_135727`. Se usa como sufijo en todos los archivos de output para que múltiples ejecuciones no se sobreescriban.

```python
self.out_dir.mkdir(parents=True, exist_ok=True)
```

- `parents=True`: crea directorios padres si no existen (`output/subdir/` aunque `output/` no exista)
- `exist_ok=True`: no falla si el directorio ya existe (idempotente)

### 5.2 Sistema de logging

#### Configuración del logger

```python
logger = logging.getLogger(f"etl_pipeline_{self.run_id}")
logger.setLevel(logging.DEBUG)
```

**Niveles de logging:**

| Nivel | Valor numérico | Cuándo usarlo |
|---|---|---|
| `DEBUG` | 10 | Detalles internos para debugging |
| `INFO` | 20 | Operaciones normales del pipeline |
| `WARNING` | 30 | Anomalías detectadas — no fatales |
| `ERROR` | 40 | Fallos que interrumpen el flujo |
| `CRITICAL` | 50 | Fallos que requieren intervención inmediata |

**Por qué `setLevel(DEBUG)` en el logger pero `INFO` en el handler de consola:**

```python
logger.setLevel(logging.DEBUG)    # El logger acepta DEBUG y superiores
console_h.setLevel(logging.INFO)  # La consola muestra INFO y superiores
file_h.setLevel(logging.DEBUG)    # El archivo guarda TODO, incluyendo DEBUG
```

Esto permite ver output limpio en consola (INFO+) mientras el archivo de log captura todo el detalle (DEBUG+) para auditoría posterior.

#### Tres handlers simultáneos

```python
# 1. Consola — INFO+ — para ejecución interactiva
console_h = logging.StreamHandler(sys.stdout)

# 2. Archivo timestamped — DEBUG+ — para auditoría
file_h = logging.FileHandler(f"logs/etl_run_{self.run_id}.log")

# 3. Latest log — DEBUG+ — sobreescrito cada run — para debugging rápido
latest_h = logging.FileHandler("logs/etl_latest.log", mode="w")
```

**Por qué `mode="w"` en el latest log:**  
`"w"` (write) sobreescribe el archivo cada ejecución. Esto garantiza que `etl_latest.log` siempre refleja la ejecución más reciente — útil para `tail -f logs/etl_latest.log` en debugging.

#### Formato del log

```
2026-04-06 10:23:41 | INFO     | extract    | app_store: 5,000 rows × 11 columns
│                     │          │             │
│                     │          │             └── Mensaje con contexto
│                     │          └────────────── Stage del pipeline
│                     └───────────────────────── Nivel
└─────────────────────────────────────────────── Timestamp ISO
```

### 5.3 Stage 1: extract()

```python
sql_map = {
    "app_store" : "01_extract_app_store.sql",
    "streaming" : "02_extract_streaming.sql",
    "billing"   : "03_extract_billing.sql",
}

for source, sql_file in sql_map.items():
    query = self._load_sql(sql_file)
    df = self._execute_sql(query, stage="extract")
    extracted[source] = df
```

**Por qué un diccionario `sql_map`:**  
Permite iterar sobre fuentes sin repetir código. Agregar una cuarta fuente requiere solo una nueva entrada en el diccionario — el loop la procesará automáticamente.

**`pd.read_sql_query(query, conn)`:**  
Lee el resultado completo de la query SQL directamente a un DataFrame. Internamente usa el cursor de sqlite3, itera sobre los resultados y construye el DataFrame en memoria. Para datasets muy grandes (>10M filas), es preferible leer en chunks con `chunksize=`.

### 5.4 Stage 2: transform()

#### Por qué transformar en Python y no todo en SQL

| Operación | SQL | Python (pandas) |
|---|---|---|
| `clip()` — capado de outliers | Posible pero verboso | ✓ Una línea |
| `quantile()` — percentiles dinámicos | Muy limitado en SQLite | ✓ Nativo |
| `pd.cut()` — bins basados en datos | No posible | ✓ Nativo |
| `groupby().agg()` — agregaciones complejas | Posible | ✓ Más flexible |
| `merge()` con outer join multi-fuente | Complejo | ✓ Una línea |
| Lambda functions en aggregations | No posible | ✓ Nativo |

#### Capado de outliers

```python
df_app["revenue_usd"] = df_app["revenue_usd"].clip(upper=REVENUE_OUTLIER_CAP)
```

**`clip(upper=500)`:**  
Reemplaza todos los valores mayores a 500 con exactamente 500. Equivalente a `min(valor, 500)` aplicado a toda la columna vectorialmente.

**Por qué 500 USD como techo:**  
99th percentile del revenue en compras de App Store reales. Valores sobre este umbral son errores de procesamiento de pagos — no transacciones legítimas.

#### Aggregaciones con lambda

```python
app_primary_device = ("device_type", lambda x: x.mode()[0])
```

**`x.mode()[0]`:**  
- `x.mode()` devuelve una Series con los valores más frecuentes (puede haber empates)
- `[0]` selecciona el primero en caso de empate
- Esta es la forma idiomática pandas de calcular la moda en un `groupby().agg()`

**Por qué no `x.value_counts().index[0]`:**  
Ambos producen el mismo resultado, pero `mode()` es más semántico y maneja correctamente los casos de empate.

#### Outer join multi-source

```python
unified = (
    app_summary
    .merge(str_summary, on="user_id", how="outer")
    .merge(bil_summary, on="user_id", how="outer")
)
```

**Tipos de join en pandas:**

| `how=` | Conserva | Resultado si usuario solo en una fuente |
|---|---|---|
| `"inner"` | Solo usuarios en AMBAS fuentes | Se pierde el usuario |
| `"left"` | Todos los del DataFrame izquierdo | NaN en columnas de la derecha |
| `"outer"` | Todos los usuarios de AMBAS fuentes | NaN en columnas donde no aparece |

Usamos `"outer"` para no perder ningún usuario. Un usuario que solo tiene App Store pero no streaming ni billing aún es valioso — sus NaN en streaming y billing son información (ausencia de comportamiento).

#### Columnas de linaje de datos

```python
unified["in_app_store"] = unified["app_total_events"].notna().astype(int)
unified["data_sources"] = (
    unified["in_app_store"].astype(str) + "_" +
    unified["in_streaming"].astype(str) + "_" +
    unified["in_billing"].astype(str)
)
```

**`notna().astype(int)`:**  
Si `app_total_events` es NaN → el usuario no tiene App Store → `in_app_store = 0`.  
Si `app_total_events` tiene valor → el usuario tiene App Store → `in_app_store = 1`.

**Formato del `data_sources`:**  
`"1_1_0"` significa: App Store ✓, Streaming ✓, Billing ✗. Permite filtrar segmentos con una sola condición de string: `df[df["data_sources"] == "1_1_1"]`.

### 5.5 Stage 3: load()

```python
unified.to_parquet(parquet_path, index=False, engine="pyarrow")
```

**`index=False`:**  
No guarda el índice de pandas como columna en el Parquet. El índice (0, 1, 2...) no tiene valor semántico y ocuparía espacio innecesario.

**`engine="pyarrow"`:**  
pyarrow es el motor estándar de la industria para Parquet. Alternativa es `fastparquet`, pero pyarrow tiene mejor compatibilidad con Spark, BigQuery y Power BI.

**Por qué Parquet como formato primario:**

| Característica | Parquet | CSV |
|---|---|---|
| Compresión | ✓ Columnar (~70% menos espacio) | ✗ Sin compresión |
| Tipos de datos | ✓ Preserva tipos exactos | ✗ Todo es string al leer |
| Velocidad de lectura | ✓ Lee solo columnas necesarias | ✗ Lee todo el archivo |
| Compatibilidad BI | ✓ Power BI, Spark, BigQuery | ✓ Universal |

**Round-trip verification:**

```python
df_verify = pd.read_parquet(parquet_path)
assert len(df_verify) == len(unified), "Row count mismatch!"
```

El `assert` verifica que el archivo escrito tiene exactamente el mismo número de filas que el DataFrame original. Es una validación mínima pero crítica — un fallo aquí indica corrupción del archivo.

### 5.6 Stage 4: validate()

#### Las 5 dimensiones de calidad

```python
# Completeness: % de filas sin nulos en columnas críticas
completeness = df[["user_id","etl_run_id","source_count"]].notna().all(axis=1).sum() / n
```

**`notna().all(axis=1)`:**  
- `.notna()`: True donde no hay nulo
- `.all(axis=1)`: True solo si TODAS las columnas en esa fila son True (no nulas)
- `.sum()`: cuenta las filas completamente no nulas
- `/ n`: convierte a proporción

```python
# Uniqueness: % de user_id únicos
uniqueness = df["user_id"].nunique() / n
```

Si `uniqueness < 1.0` hay duplicados de `user_id` en el dataset unificado — falla grave porque cada fila debe representar exactamente un usuario.

```python
# Consistency: % de rows con source_count en rango válido [1, 3]
consistency = df["source_count"].between(1, 3).sum() / n
```

`source_count = 0` indicaría un usuario sin ninguna fuente — imposible si el merge funcionó correctamente. `source_count > 3` indicaría más fuentes de las existentes.

```python
# Validity: % de rows con data_sources en formato correcto
validity = df["data_sources"].str.match(r"^[01]_[01]_[01]$").sum() / n
```

**`str.match(r"^[01]_[01]_[01]$")`:**  
Expresión regular que valida el formato exacto de `data_sources`:
- `^` — inicio del string
- `[01]` — exactamente un carácter: 0 o 1
- `_` — guión bajo literal
- `$` — fin del string

Valores válidos: `"0_0_1"`, `"1_0_0"`, `"1_1_1"`, etc. Valores inválidos: `"2_1_0"`, `"1_1"`, `""`.

### 5.7 Orquestador: run()

```python
def run(self):
    pipeline_start = datetime.now()
    
    t0 = datetime.now()
    extracted = self.extract()
    timing["extract"] = (datetime.now() - t0).total_seconds()
```

**`datetime.now() - t0`:**  
Resta dos objetos `datetime` — produce un `timedelta`. `.total_seconds()` convierte el `timedelta` a segundos decimales (e.g., `0.77`).

**Por qué timing por stage:**  
Si el pipeline es lento, el timing por stage indica inmediatamente dónde está el cuello de botella — extract (SQL lento), transform (pandas lento), load (I/O lento).

---

## 6. Ejecución end-to-end

### Opción A — Notebook (recomendado para presentación)

```bash
jupyter notebook case_05_etl_pipeline.ipynb
```

Ejecutar todas las celdas en orden. El notebook regenera los datos, ejecuta el pipeline completo y muestra todos los outputs inline.

### Opción B — Pipeline directo (producción)

```python
from etl_pipeline import ETLPipeline

pipeline = ETLPipeline(
    db_path = "data/apple_signals.db",
    sql_dir = "sql/",
    out_dir = "output/",
    log_dir = "logs/",
)
results = pipeline.run()

# Acceder al quality report
print(results["quality_report"]["report_text"])

# Acceder al dataset unificado
df = results["unified"]
print(df.shape)

# Acceder a los paths de output
print(results["output_paths"]["parquet_path"])
```

### Opción C — Google Colab (dataset completo)

```python
# En Colab, primero instalar dependencias
!pip install pyarrow -q

# Clonar el repositorio
!git clone https://github.com/igm4487/case-05-etl-pipeline.git
%cd case-05-etl-pipeline

# Generar dataset completo (500K)
!python generate_data.py --n 500000 --seed 42

# Ejecutar pipeline
from etl_pipeline import ETLPipeline
pipeline = ETLPipeline()
results = pipeline.run()
```

---

## 7. Interpretación de outputs

### 7.1 Quality Report

```
====================================================
  DATA QUALITY REPORT — 20260406_135727
====================================================
  Rows evaluated   : 1,000
----------------------------------------------------
  Completeness   : 100.00%  ✓ PASS
  Uniqueness     : 100.00%  ✓ PASS
  Consistency    : 100.00%  ✓ PASS
  Timeliness     : 100.00%  ✓ PASS
  Validity       : 100.00%  ✓ PASS
----------------------------------------------------
  OVERALL SCORE    : 100.00%  ✓ PIPELINE APPROVED
====================================================
```

**Cómo interpretar cada dimensión:**

| Dimensión | Si falla (< 98%) | Causa más probable |
|---|---|---|
| Completeness | Hay nulos en columnas críticas | Error en el merge — user_id nulo |
| Uniqueness | Hay user_id duplicados | El outer join creó duplicados |
| Consistency | source_count fuera de [1,3] | Bug en columnas de linaje |
| Timeliness | etl_processed_at no es hoy | Pipeline ejecutado con datos de caché |
| Validity | data_sources con formato incorrecto | Bug en concatenación de flags |

### 7.2 Estructura del dataset unificado

El dataset resultante tiene una fila por `user_id` con prefijos que indican la fuente:

| Prefijo | Fuente | Ejemplo de columna |
|---|---|---|
| `app_` | App Store | `app_total_revenue`, `app_conversion_rate` |
| `stream_` | Streaming | `stream_total_minutes`, `stream_completion_rate` |
| `billing_` | Billing | `billing_lifetime_revenue`, `billing_churn_risk` |
| `in_` | Linaje | `in_app_store`, `in_streaming`, `in_billing` |
| `etl_` | Metadata | `etl_run_id`, `etl_processed_at` |

### 7.3 Archivos de log

```bash
# Ver el log de la última ejecución en tiempo real
tail -f logs/etl_latest.log

# Ver solo warnings y errores
grep "WARNING\|ERROR" logs/etl_latest.log

# Ver timing de cada stage
grep "completed in" logs/etl_latest.log
```

---

## 8. Gobierno y estándares

### 8.1 Reproducibilidad

```python
SEED = 42                    # Semilla global
np.random.seed(SEED)         # NumPy
random.seed(SEED)            # Python stdlib random
```

Con `--seed 42`, `generate_data.py` siempre produce exactamente los mismos datasets. Esto garantiza que los resultados del pipeline son idénticos en cualquier máquina.

### 8.2 Conventional Commits

```bash
# Ejemplos de commits correctos
git commit -m "feat(extract): add CTE-based deduplication for app_store_events"
git commit -m "fix(transform): handle NaN in app_major_version parsing"
git commit -m "docs(manual): add SQL window functions reference section"
git commit -m "data(generate): increase billing anomaly rate to 1.5%"
git commit -m "refactor(pipeline): consolidate logging into _log() helper"
```

**Tipos de commit:**

| Tipo | Cuándo |
|---|---|
| `feat` | Nueva funcionalidad |
| `fix` | Corrección de bug |
| `docs` | README, MANUAL, comentarios |
| `data` | Cambios en generación de datos |
| `refactor` | Mejora sin cambio funcional |
| `test` | Validaciones y quality checks |

### 8.3 Docstring standard (NumPy style)

```python
def mi_funcion(param1: str, param2: int = 42) -> pd.DataFrame:
    """
    Descripción breve en una línea.

    Descripción larga opcional si la función es compleja.

    Parameters
    ----------
    param1 : str
        Descripción del primer parámetro.
    param2 : int, optional
        Descripción del segundo parámetro (default: 42).

    Returns
    -------
    pd.DataFrame
        Descripción del DataFrame retornado y sus columnas clave.

    Raises
    ------
    FileNotFoundError
        Si param1 no existe como ruta de archivo.

    Notes
    -----
    Cualquier nota técnica relevante para el implementador.
    """
```

---

## 9. Troubleshooting

### Error: `FileNotFoundError: data/apple_signals.db`

```bash
# Solución: generar los datos primero
python generate_data.py --n 10000
```

### Error: `sqlite3.OperationalError: no such table: app_store_events`

```bash
# Verificar que la BD tiene las tablas
python -c "
import sqlite3, pandas as pd
conn = sqlite3.connect('data/apple_signals.db')
print(pd.read_sql('SELECT name FROM sqlite_master WHERE type=\"table\"', conn))
conn.close()
"
# Si está vacía, regenerar datos
python generate_data.py --n 10000
```

### Error: `ModuleNotFoundError: No module named 'pyarrow'`

```bash
pip install pyarrow --break-system-packages
```

### El notebook tarda más de 60 segundos

```bash
# Reducir N para el notebook
# En la celda de Setup, cambiar:
N = 5000    # en lugar de 10000
```

### El quality report muestra dimensiones fallidas

```python
# Inspeccionar el dataset para diagnosticar
df = results["unified"]

# Completeness
print(df[["user_id","etl_run_id","source_count"]].isna().sum())

# Uniqueness
print(f"Duplicated user_ids: {df['user_id'].duplicated().sum()}")

# Consistency
print(df["source_count"].value_counts())

# Validity
invalid = df[~df["data_sources"].str.match(r"^[01]_[01]_[01]$")]
print(f"Invalid data_sources: {len(invalid)}")
print(invalid["data_sources"].unique())
```

---

*Manual Técnico — Case 05 ETL Pipeline · Israel Gómez Millán · igm4487@gmail.com*

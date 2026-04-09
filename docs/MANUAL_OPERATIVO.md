# MANUAL OPERATIVO — Dashboards
## Case 05: Automated ETL Pipeline — Apple Product Signals Unification

**Author:** Israel Gómez Millán · igm4487@gmail.com · [linkedin.com/in/igm4487](https://linkedin.com/in/igm4487)  
**Versión:** 1.0 · **Fecha:** 2024  
**Aplica a:** Streamlit Dashboard (`dashboard.py`) · Power BI Report

---

## Propósito de este documento

Este manual describe, paso a paso, cómo instalar, ejecutar, operar y mantener los dos dashboards del Case 05. Está dirigido a analistas y usuarios de negocio — no requiere conocimiento de programación para las secciones de operación.

---

## Índice

1. [Requisitos previos](#1-requisitos-previos)
2. [Dashboard Streamlit — Instalación](#2-dashboard-streamlit--instalación)
3. [Dashboard Streamlit — Ejecución](#3-dashboard-streamlit--ejecución)
4. [Dashboard Streamlit — Tab 1: Pipeline Monitor](#4-tab-1-pipeline-monitor)
5. [Dashboard Streamlit — Tab 2: Unified Analysis](#5-tab-2-unified-analysis)
6. [Dashboard Streamlit — Sidebar y controles](#6-sidebar-y-controles)
7. [Dashboard Power BI — Conexión de datos](#7-power-bi--conexión-de-datos)
8. [Dashboard Power BI — Navegación por páginas](#8-power-bi--navegación-por-páginas)
9. [Dashboard Power BI — Uso de filtros y slicers](#9-power-bi--uso-de-filtros-y-slicers)
10. [Actualización de datos](#10-actualización-de-datos)
11. [Interpretación de métricas clave](#11-interpretación-de-métricas-clave)
12. [Preguntas frecuentes y troubleshooting](#12-preguntas-frecuentes-y-troubleshooting)
13. [Integración con el gobierno del dato](#13-integración-con-el-gobierno-del-dato)

---

## 1. Requisitos previos

### 1.1 Para el dashboard Streamlit

| Requisito | Versión mínima | Verificar con |
|---|---|---|
| Python | 3.9+ | `python --version` |
| pip | 22.0+ | `pip --version` |
| Streamlit | 1.28+ | `pip show streamlit` |
| Plotly | 5.0+ | `pip show plotly` |
| pandas | 2.0+ | `pip show pandas` |
| pyarrow | 12.0+ | `pip show pyarrow` |

El repositorio debe tener los datos generados en `data/apple_signals.db`. Si no existen, ver sección 10.

### 1.2 Para el dashboard Power BI

| Requisito | Versión mínima | Notas |
|---|---|---|
| Power BI Desktop | Abril 2023+ | Descarga gratuita en microsoft.com |
| Archivo de datos | — | `output/unified_dataset_v1_*.parquet` o `.csv` |
| Power BI Service | Pro o Premium | Solo para publicación compartida |

---

## 2. Dashboard Streamlit — Instalación

### Paso 1 — Clonar el repositorio

```bash
git clone https://github.com/igm4487/case-05-etl-pipeline.git
cd case-05-etl-pipeline
```

**Qué hace este comando:**  
`git clone` descarga todos los archivos del repositorio a tu máquina local. `cd` entra a la carpeta del proyecto.

### Paso 2 — Crear entorno virtual

```bash
# macOS / Linux
python -m venv .venv
source .venv/bin/activate

# Windows
python -m venv .venv
.venv\Scripts\activate
```

**Por qué crear un entorno virtual:**  
Un entorno virtual aísla las dependencias del proyecto de tu instalación global de Python. Esto evita conflictos de versiones con otros proyectos. Sabrás que está activo porque el prompt cambia a `(.venv)`.

### Paso 3 — Instalar dependencias

```bash
pip install -r requirements.txt
```

**Qué instala:**  
pandas, numpy, pyarrow, matplotlib, seaborn, streamlit, plotly y jupyter. El proceso tarda aproximadamente 2-3 minutos en una conexión estándar.

**Verificar instalación exitosa:**
```bash
python -c "import streamlit, plotly, pandas; print('Instalación correcta')"
```

### Paso 4 — Generar los datos

```bash
python generate_data.py --n 10000
```

**Qué sucede:**  
El script genera tres datasets sintéticos (App Store, Streaming, Billing) y los carga en una base de datos SQLite en `data/apple_signals.db`. El proceso tarda menos de 5 segundos para N=10,000.

**Salida esperada en consola:**
```
2024-01-15 10:00:00 | INFO | generate | CASE 05 — ETL PIPELINE: DATA GENERATION
2024-01-15 10:00:00 | INFO | generate | N = 10,000 | SEED = 42
...
2024-01-15 10:00:05 | INFO | generate | Data generation complete.
```

Si ves esta salida, los datos están listos.

---

## 3. Dashboard Streamlit — Ejecución

### Paso 1 — Iniciar el servidor

```bash
streamlit run dashboard.py
```

**Qué sucede al ejecutar este comando:**

1. Streamlit inicia un servidor web local en el puerto 8501
2. Se abre automáticamente el navegador en `http://localhost:8501`
3. Si el navegador no se abre automáticamente, copia la URL de la consola:

```
  You can now view your Streamlit app in your browser.
  Local URL: http://localhost:8501
  Network URL: http://192.168.1.x:8501
```

### Paso 2 — Esperar la carga inicial

Al abrir el dashboard por primera vez verás un spinner con el mensaje "Loading pipeline data...". Este proceso:
- Ejecuta las tres queries SQL de extracción
- Aplica las transformaciones Python
- Calcula el score de calidad

Tarda aproximadamente 3-5 segundos. Las cargas subsecuentes son instantáneas gracias al caché de Streamlit (`@st.cache_data`).

### Paso 3 — Detener el servidor

Cuando termines, ve a la terminal y presiona `Ctrl + C`.

```
  Stopping...
```

---

## 4. Tab 1 — Pipeline Monitor

Este tab muestra el estado de las cuatro etapas del pipeline ETL. Es la vista técnica del proceso.

### 4.1 Barra de KPIs superior

Al abrir el dashboard verás cinco métricas en la parte superior:

| Métrica | Qué significa |
|---|---|
| **Total Raw Records** | Suma de filas en las tres fuentes antes de cualquier procesamiento |
| **Unified Users** | Usuarios únicos en el dataset final después de unificar |
| **Features per User** | Número de columnas en el dataset unificado (indicador de riqueza) |
| **Full Coverage Users** | Usuarios que aparecen en las tres fuentes simultáneamente |
| **Quality Score** | Score overall del pipeline (verde = aprobado, rojo = fallido) |

### 4.2 Stage 1 — Extract

Verás tres tarjetas, una por fuente. Cada tarjeta muestra:

- **Número de filas extraídas** — resultado después de aplicar las queries SQL
- **Anomalías detectadas** — duplicados eliminados, clock-skew corregidos, montos negativos corregidos
- **Técnicas SQL aplicadas** — referencia a las técnicas usadas en cada query

**Las tarjetas en color naranja** indican que se detectaron y corrigieron anomalías — esto es esperado y deseable. El pipeline fue diseñado para encontrarlas.

Debajo de las tarjetas hay dos gráficas:
- **Revenue Tiers (App Store):** distribución de eventos por tier de revenue clasificados mediante SQL `CASE WHEN`
- **Payment Risk (Billing):** distribución de riesgo de pago calculada con scoring SQL compuesto

### 4.3 Stage 2 — Transform

Cuatro métricas muestran las correcciones aplicadas en Python:

| Métrica | Cuándo preocuparse |
|---|---|
| Revenue Outliers Capped | Normal hasta ~5% del total |
| Duration Outliers Capped | Normal hasta ~2% del total |
| Nulls Imputed (payment) | Normal hasta ~3% del total |
| Power Users Identified | Siempre debe ser ~10% del total de usuarios con streaming |

Las dos gráficas muestran la cobertura de fuentes por usuario y la distribución de revenue post-corrección.

### 4.4 Stage 3 — Load

Tres tarjetas muestran los archivos generados:

- **Parquet (Primary):** tamaño del archivo columnar principal
- **CSV (Secondary):** tamaño del archivo de respaldo
- **Audit Logs:** número de archivos de log generados

**Log viewer:** haz clic en "📋 Latest Pipeline Log" para ver las últimas 40 líneas del log. Los colores indican:
- **Verde** — operación exitosa o pipeline aprobado
- **Naranja** — advertencia detectada (anomalía corregida)
- **Rojo** — error que requiere atención
- **Gris** — log informativo normal

### 4.5 Stage 4 — Validate

El quality gate muestra dos visualizaciones:

**Barra horizontal de dimensiones:** cada barra representa una dimensión de calidad. La línea punteada marca el umbral del 98%. Barras verdes = aprobado, rojas = fallido.

**Gauge circular:** muestra el score overall. La zona verde (98-100%) indica pipeline aprobado.

Debajo hay una tabla con el detalle de cada dimensión, su score exacto y su umbral.

**Cuándo actuar:** si cualquier dimensión aparece en rojo, consultar la sección 12 (Troubleshooting).

---

## 5. Tab 2 — Unified Analysis

Este tab muestra los insights de negocio sobre el dataset unificado. Es la vista analítica.

### 5.1 Filtros interactivos

En la parte superior hay tres filtros. Al cambiar cualquiera, **todas las visualizaciones se actualizan automáticamente**.

| Filtro | Opciones | Cuándo usarlo |
|---|---|---|
| **Source Coverage** | All Users / All 3 Sources / App Store only / Streaming only / Billing only | Para enfocar el análisis en usuarios de un dominio específico |
| **Subscription Plan** | All Plans / individual / family / student / enterprise | Para segmentar por tipo de suscripción |
| **Primary Device** | All Devices / iPhone / iPad / Mac / Apple Watch / Apple TV | Para analizar comportamiento por dispositivo |

**Nota importante:** el caption debajo de los filtros muestra cuántos usuarios quedan activos con la combinación seleccionada. Si el número es muy bajo (< 50), algunos gráficos mostrarán el mensaje "Not enough users" — esto es normal.

### 5.2 KPIs dinámicos

Los cinco KPIs debajo de los filtros cambian según la selección activa:

| KPI | Cómo interpretar |
|---|---|
| **Avg App Revenue** | Revenue promedio de App Store por usuario en el segmento seleccionado |
| **Avg Streaming** | Minutos de streaming promedio por usuario |
| **Avg LTV** | Lifetime Value promedio de billing |
| **Churn Risk Rate** | Porcentaje de usuarios con riesgo de churn en el segmento |
| **Power Users** | Conteo de usuarios en el top 10% de tiempo de streaming |

### 5.3 Gráfica: Revenue vs Streaming Engagement

**Qué muestra:** scatter plot donde cada punto es un usuario. El eje X es minutos de streaming, el eje Y es revenue de App Store. Los puntos naranjas son power users (top 10% en streaming).

**Cómo leer:** si los puntos naranjas tienden a estar más arriba (mayor revenue), hay correlación positiva entre engagement de streaming y monetización en App Store.

**Disponible solo para:** usuarios con cobertura en las tres fuentes. Si el filtro de Source Coverage está en "App Store only", esta gráfica mostrará el mensaje de datos insuficientes.

### 5.4 Gráfica: Avg Lifetime Revenue by Plan Type

**Qué muestra:** barras del LTV promedio por tipo de plan de suscripción.

**Cómo leer:** el plan con la barra más alta genera más revenue acumulado por usuario. Esto informa decisiones de pricing y promociones de upgrade.

### 5.5 Gráfica: Churn Risk Rate by Content Preference

**Qué muestra:** tasa de churn risk por tipo de contenido preferido. La línea punteada marca el 20% como baseline de referencia.

**Cómo leer:** barras rojas (sobre 20%) indican segmentos con riesgo elevado. Barras verdes (bajo 20%) son segmentos saludables. Si podcast o audiobook tiene mayor churn que music, puede indicar menor satisfacción con el catálogo de contenido no musical.

### 5.6 Gráfica: Avg App Conversion Rate by Device

**Qué muestra:** tasa de conversión promedio (eventos de purchase / total eventos) por dispositivo primario.

**Cómo leer:** el dispositivo con mayor tasa de conversión es el canal más efectivo para monetización. Esta información puede usarse para priorizar experiencias de compra en ese dispositivo.

### 5.7 Sección: High-Value vs Standard Users

Esta sección compara dos segmentos:
- **High-Value:** usuarios con LTV por encima de la mediana del dataset
- **Standard:** usuarios con LTV igual o por debajo de la mediana

La tabla muestra 7 métricas con el valor para cada segmento y el delta porcentual. Un delta positivo en "Avg App Revenue" indica cuánto más gastan los usuarios high-value en App Store comparado con los standard.

**Disponible solo cuando:** el filtro Source Coverage incluye usuarios con datos de billing (necesario para calcular `billing_is_high_value`).

### 5.8 Preview del dataset

Al final de la página, el expander "🔍 Unified Dataset Preview" muestra las primeras 50 filas del dataset filtrado con las columnas más relevantes. Útil para verificar la consistencia de los datos.

---

## 6. Sidebar y controles

### Información de configuración

El sidebar muestra la configuración activa del pipeline:
- **SEED: 42** — semilla de reproducibilidad (no modificar)
- **Revenue cap: $500** — umbral de corrección de outliers
- **Duration cap: 7200s** — umbral de corrección de sesiones largas
- **Quality threshold: 98%** — mínimo aceptable para aprobar el pipeline

### Botón "▶ Run Pipeline"

Al hacer clic ejecuta el pipeline completo de nuevo a través de la clase `ETLPipeline`. Útil si regeneraste los datos con `generate_data.py` y quieres ver los resultados actualizados sin reiniciar el servidor.

**Cuándo usarlo:**
1. Después de ejecutar `python generate_data.py --n 10000` con nuevos parámetros
2. Después de modificar un archivo SQL en `sql/`
3. Cuando quieras forzar la actualización del caché

---

## 7. Power BI — Conexión de datos

### Paso 1 — Abrir Power BI Desktop

Abre Power BI Desktop. Si no lo tienes instalado, descárgalo en [powerbi.microsoft.com](https://powerbi.microsoft.com) (gratuito).

### Paso 2 — Conectar al archivo de datos

**Opción A — Parquet (recomendado):**

1. Clic en `Home` → `Get Data` → `More...`
2. Buscar "Parquet" en el buscador
3. Seleccionar el archivo `output/unified_dataset_v1_*.parquet`
4. Clic en `OK` → `Load`

**Opción B — CSV (alternativa):**

1. Clic en `Home` → `Get Data` → `Text/CSV`
2. Seleccionar el archivo `output/unified_dataset_v1_*.csv`
3. En la vista previa, verificar que el delimitador sea coma (`,`)
4. Clic en `Load`

### Paso 3 — Verificar tipos de columna en Power Query

Después de cargar, ir a `Home` → `Transform Data` para abrir Power Query Editor.

Verificar que las siguientes columnas tengan el tipo correcto:

| Columna | Tipo correcto | Cómo cambiarlo |
|---|---|---|
| `user_id` | Text | Clic en ícono de tipo → Text |
| `source_count` | Whole Number | Clic en ícono de tipo → Whole Number |
| `app_total_revenue` | Decimal Number | Clic en ícono de tipo → Decimal Number |
| `stream_total_minutes` | Decimal Number | Ídem |
| `billing_lifetime_revenue` | Decimal Number | Ídem |
| `etl_processed_at` | Date/Time | Clic en ícono de tipo → Date/Time |
| `billing_churn_risk` | Whole Number | Clic en ícono de tipo → Whole Number |

Cuando estén correctos, clic en `Home` → `Close & Apply`.

### Paso 4 — Crear tabla de medidas

1. En el panel de Fields (derecha), clic derecho en el nombre de la tabla
2. Seleccionar `New Table`
3. Escribir: `_Measures = {1}` y Enter
4. Ahora creas todas las medidas DAX dentro de esta tabla

### Paso 5 — Crear las medidas DAX principales

Para cada medida:
1. Clic derecho en `_Measures` → `New Measure`
2. Escribir el nombre y la fórmula DAX
3. Presionar Enter

**Medidas esenciales para empezar:**

```dax
Total Users = COUNTROWS(unified_dataset)
```
```dax
Avg App Revenue =
AVERAGEX(
    FILTER(unified_dataset, unified_dataset[app_total_revenue] > 0),
    unified_dataset[app_total_revenue]
)
```
```dax
Churn Risk Rate =
DIVIDE(
    CALCULATE(COUNTROWS(unified_dataset), unified_dataset[billing_churn_risk] = 1),
    [Total Users],
    0
)
```
```dax
Full Coverage % =
DIVIDE(
    CALCULATE(COUNTROWS(unified_dataset), unified_dataset[source_count] = 3),
    [Total Users],
    0
)
```

El catálogo completo de medidas está en `POWERBI_SPEC.md`.

### Paso 6 — Crear columnas calculadas

Para la columna `User Segment`:

1. Clic derecho en la tabla `unified_dataset` → `New Column`
2. Escribir la fórmula:

```dax
User Segment =
SWITCH(
    TRUE(),
    unified_dataset[billing_is_high_value] = 1 && unified_dataset[stream_is_power_user] = 1,
        "Champion",
    unified_dataset[billing_is_high_value] = 1 && unified_dataset[billing_churn_risk] = 1,
        "At Risk High-Value",
    unified_dataset[billing_is_high_value] = 1,
        "Loyal High-Value",
    unified_dataset[stream_is_power_user] = 1,
        "Engaged Standard",
    unified_dataset[billing_churn_risk] = 1,
        "Churn Risk",
    "Standard"
)
```

---

## 8. Power BI — Navegación por páginas

El reporte tiene cinco páginas. Para navegar entre ellas usa la barra de páginas en la parte inferior de Power BI Desktop, o los botones de navegación configurados en cada página.

### Página 1 — Pipeline Overview

**Propósito:** vista ejecutiva del estado del pipeline y cobertura de datos.

**Cómo leer:** el donut chart de Source Coverage muestra qué proporción de usuarios tiene cobertura completa (3 fuentes) vs parcial. Un valor alto en "Full Coverage" indica buena integración entre dominios.

**Cuándo revisar esta página:** siempre que se ejecute un nuevo ciclo del pipeline, para verificar que los KPIs de calidad se mantienen sobre el umbral del 98%.

### Página 2 — Revenue & Monetization

**Propósito:** análisis de revenue de App Store y patrones de monetización por plan y dispositivo.

**Cómo leer:** la matriz de conversión (Device × Plan) es el visual más accionable — muestra qué combinación de dispositivo y plan genera mayor tasa de compra. Las celdas más oscuras indican mayor conversión.

**Pregunta de negocio que responde:** ¿En qué dispositivo y plan debo concentrar las promociones de App Store para maximizar conversión?

### Página 3 — Streaming Engagement

**Propósito:** comportamiento de usuarios en Apple Music, Podcasts y Radio.

**Cómo leer:** el scatter de Streaming vs Revenue muestra si los usuarios que más consumen contenido también generan más revenue en App Store. Si hay correlación positiva, el engagement de streaming es un predictor de monetización.

**Pregunta de negocio que responde:** ¿Los usuarios más activos en streaming son también los más valiosos en términos de revenue?

### Página 4 — Subscription & Churn Risk

**Propósito:** salud de la base de suscriptores e identificación de usuarios en riesgo.

**Cómo leer:** la tabla de "At-Risk Users" en la parte inferior lista los usuarios high-value con `billing_churn_risk = 1`. Estos son el segmento de mayor prioridad para intervención — alto valor, alto riesgo.

**Pregunta de negocio que responde:** ¿Quiénes son los usuarios que valen más y están a punto de cancelar?

### Página 5 — User Segmentation

**Propósito:** perfiles de segmentos para decisiones de targeting y personalización.

**Cómo leer:** la tabla de KPIs por segmento permite comparar todos los segmentos simultáneamente. El segmento "Champion" (high-value + power user) es la referencia para entender cómo es el usuario ideal.

**Pregunta de negocio que responde:** ¿Cuáles son las características que distinguen a los mejores usuarios y cómo movemos a otros segmentos hacia ese perfil?

---

## 9. Power BI — Uso de filtros y slicers

### Filtros de página vs filtros de visual

**Filtros de página** (panel de filtros a la derecha) afectan todos los visuales de la página actual. Úsalos para análisis de un segmento específico.

**Filtros de visual** afectan solo el visual seleccionado. Para aplicarlos, selecciona el visual → panel Filters → arrastra el campo.

### Slicers recomendados por página

| Página | Slicer principal | Para qué sirve |
|---|---|---|
| Pipeline Overview | `etl_run_id` | Comparar ejecuciones del pipeline |
| Revenue | `billing_plan_type` | Ver revenue por tipo de suscripción |
| Streaming | `stream_primary_content` | Filtrar por tipo de contenido |
| Subscription | `billing_churn_risk` | Aislar usuarios en riesgo |
| Segmentation | `User Segment` | Ver métricas de un segmento específico |

### Cross-filtering

Power BI activa el cross-filtering automáticamente. Al hacer clic en cualquier barra, sección de donut o punto del scatter, **todos los demás visuales de la página se filtran** para mostrar solo ese subconjunto. Para limpiar el filtro, haz clic de nuevo en el mismo elemento o en un área vacía del visual.

---

## 10. Actualización de datos

### Cuándo actualizar

Los datos deben actualizarse cuando:
- Se genera un nuevo ciclo del ETL pipeline
- Se modifica el tamaño del dataset (`--n`)
- Se detectan anomalías inusuales en el Quality Score

### Proceso de actualización — Streamlit

```bash
# 1. Regenerar datos
python generate_data.py --n 10000 --seed 42

# 2. El dashboard detecta los cambios automáticamente
#    si ya está corriendo. Si no, reiniciar:
streamlit run dashboard.py
```

El caché de Streamlit (`@st.cache_data`) se invalida automáticamente cuando el archivo `data/apple_signals.db` cambia.

### Proceso de actualización — Power BI Desktop

1. Regenerar el archivo Parquet o CSV ejecutando el pipeline:
```bash
python -c "
from etl_pipeline import ETLPipeline
ETLPipeline().run()
"
```
2. En Power BI Desktop, ir a `Home` → `Refresh`
3. Power BI recarga todos los datos desde el archivo

### Proceso de actualización — Power BI Service (publicado)

Si el reporte está publicado en Power BI Service y el archivo está en OneDrive o SharePoint:

1. El refresh se puede configurar como automático: `Dataset settings` → `Scheduled refresh`
2. Frecuencia recomendada para este pipeline: **diaria** o **bajo demanda**
3. Asegurarse de que el archivo Parquet/CSV esté en la ruta configurada en el Gateway

---

## 11. Interpretación de métricas clave

### Quality Score

| Rango | Interpretación | Acción |
|---|---|---|
| 100% | Pipeline perfecto | Ninguna — continuar normalmente |
| 98-99.9% | Aprobado con observaciones menores | Revisar log para entender dimensión baja |
| 95-97.9% | Degradación significativa | Revisar datos de origen — posible cambio de schema |
| < 95% | Pipeline en alerta | Detener producción — diagnosticar urgente |

### Churn Risk Rate

| Rango | Interpretación | Acción sugerida |
|---|---|---|
| < 15% | Saludable | Mantener estrategia actual |
| 15-25% | Atención moderada | Activar campañas de retención |
| 25-35% | Riesgo elevado | Intervención directa en segmento at-risk |
| > 35% | Crítico | Escalar a equipo de producto |

### Full Coverage Users

| Rango | Interpretación |
|---|---|
| > 50% | Excelente integración entre dominios |
| 35-50% | Cobertura normal — esperable en un pipeline nuevo |
| 20-35% | Fragmentación moderada — revisar estrategia de user_id unificado |
| < 20% | Problema de integración — revisar schemas de fuentes |

### Power User Rate

Siempre debe ser aproximadamente el 10% del total de usuarios con datos de streaming. Si el valor se desvía mucho (< 5% o > 20%), puede indicar un error en el cálculo del percentil.

---

## 12. Preguntas frecuentes y troubleshooting

### Streamlit

**El dashboard no abre en el navegador**
```bash
# Abrir manualmente en el navegador:
http://localhost:8501
# Si el puerto está ocupado, especificar otro:
streamlit run dashboard.py --server.port 8502
```

**Error: "Database not found"**
```bash
# Verificar que el archivo existe:
ls data/apple_signals.db
# Si no existe, generar datos:
python generate_data.py --n 10000
```

**Las gráficas muestran "Not enough users"**
Los filtros activos han dejado muy pocos usuarios para renderizar el visual. Seleccionar "All Users" en Source Coverage para restablecer la vista completa.

**El dashboard carga muy lento**
El caché de Streamlit puede haberse invalidado. La primera carga siempre tarda más. Si persiste:
```bash
# Limpiar caché de Streamlit
streamlit cache clear
```

**Los datos no se actualizan al hacer clic en "▶ Run Pipeline"**
Esto puede ocurrir si el caché persiste. Solución:
1. `Ctrl + C` para detener el servidor
2. `streamlit run dashboard.py` para reiniciarlo

### Power BI

**Error al cargar el Parquet: "Invalid format"**
Verificar que pyarrow esté instalado y que el archivo se generó correctamente:
```bash
python -c "import pandas as pd; df = pd.read_parquet('output/unified_dataset_v1_*.parquet'); print(df.shape)"
```

**Las medidas DAX muestran error de columna no encontrada**
Verificar que el nombre de la tabla en la fórmula DAX coincide exactamente con el nombre en Power BI. El nombre por default al importar un CSV o Parquet es el nombre del archivo sin extensión.

**El visual de matriz (heatmap) muestra valores en blanco**
Ocurre cuando la combinación de filtros no tiene datos. Es normal — significa que no hay usuarios con esa combinación específica de plan y dispositivo.

**Los slicers no filtran todos los visuales**
Verificar que los visuales están en la misma página y que las interacciones entre visuales están habilitadas: `Format` → `Edit Interactions`.

---

## 13. Integración con el gobierno del dato

### Posición de este manual en el ecosistema de documentación

```
GOBIERNO DEL DATO (estándares globales)
├── Reproducibilidad        → SEED = 42, datasets nunca en Git
├── Naming conventions      → snake_case, prefijos de dominio
├── Logging standard        → INFO/WARNING/ERROR + timestamp
├── Quality framework       → 5 dimensiones, umbral 98%
├── Conventional Commits    → feat/fix/docs/data/refactor
├── Docstrings              → NumPy style
│
├── CAPA TÉCNICA
│   └── MANUAL_TECNICO.md   → SQL, Python, clases, comandos
│
└── CAPA DE CONSUMO         ← Este documento
    └── MANUAL_OPERATIVO.md → Dashboards, filtros, métricas, updates
```

### Responsabilidades por rol

| Rol | Documento de referencia | Responsabilidad |
|---|---|---|
| Data Engineer | `MANUAL_TECNICO.md` | Pipeline, SQL, Python, gobierno técnico |
| Analista / BI | `MANUAL_OPERATIVO.md` | Dashboards, filtros, interpretación |
| Ejecutivo / Stakeholder | `BUSINESS_CASE.pdf` | ROI, recomendaciones, KPIs |
| Cualquier colaborador | `README.md` | Estructura general y quick start |

### Lineage de dashboards

Los dashboards consumen el dataset unificado generado por el pipeline. El lineage completo es:

```
generate_data.py
  → data/apple_signals.db (SQLite — 3 tablas)
    → sql/01_extract_app_store.sql
    → sql/02_extract_streaming.sql
    → sql/03_extract_billing.sql
      → etl_pipeline.py (ETLPipeline.run())
        → output/unified_dataset_v1_*.parquet
        → output/unified_dataset_v1_*.csv
          → dashboard.py (Streamlit)
          → Power BI Report (POWERBI_SPEC.md)
```

Cualquier cambio en un nodo upstream impacta todos los nodos downstream. Documentar en el log de commits qué nodo fue modificado y por qué.

### Protocolo de cambios en dashboards

Antes de modificar cualquier dashboard:

1. **Crear rama:** `git checkout -b feat/dashboard-update`
2. **Documentar el cambio:** actualizar este manual en la sección correspondiente
3. **Verificar quality gate:** asegurarse de que el pipeline sigue aprobado
4. **Commit con convención:** `docs(dashboard): update churn risk interpretation`
5. **Pull request:** nunca modificar dashboards directamente en `main`

### Versionado de dashboards

| Versión | Cambio |
|---|---|
| `dashboard_v1.py` | Versión inicial — Tab 1 Pipeline Monitor + Tab 2 Unified Analysis |
| `POWERBI_SPEC_v1.md` | Especificación inicial — 5 páginas, 9 medidas base |

Cuando se publique una versión 2, mantener la versión anterior como archivo con sufijo `_deprecated` durante 30 días antes de eliminar.

---

*Manual Operativo — Case 05 ETL Pipeline · Israel Gómez Millán · igm4487@gmail.com*

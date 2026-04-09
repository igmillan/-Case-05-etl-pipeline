# POWER BI SPECIFICATION
## Case 05 — Automated ETL Pipeline: Apple Product Signals Unification

**Author:** Israel Gómez Millán · igm4487@gmail.com · linkedin.com/in/igm4487  
**Versión:** 1.0 · **Fuente de datos:** `unified_dataset_v1_*.parquet` / `unified_dataset_v1_*.csv`

---

## Instrucciones de conexión

### Opción A — Parquet (recomendado)
1. `Get Data` → `Parquet`
2. Seleccionar el archivo `output/unified_dataset_v1_*.parquet`
3. Power Query aplica tipos automáticamente desde el schema

### Opción B — CSV
1. `Get Data` → `Text/CSV`
2. Seleccionar `output/unified_dataset_v1_*.csv`
3. En Power Query, aplicar los tipos de columna del paso siguiente

### Tipos de columna en Power Query
```
user_id                   → Text
source_count              → Whole Number
in_app_store              → Whole Number
in_streaming              → Whole Number
in_billing                → Whole Number
app_total_revenue         → Decimal Number
app_total_events          → Whole Number
app_conversion_rate       → Decimal Number
stream_total_minutes      → Decimal Number
stream_completion_rate    → Decimal Number
stream_is_power_user      → Whole Number
billing_lifetime_revenue  → Decimal Number
billing_churn_risk        → Whole Number
billing_is_high_value     → Whole Number
billing_months_subscribed → Whole Number
etl_processed_at          → Date/Time
```

---

## Medidas DAX

Crear una tabla vacía llamada `_Measures` y agregar todas las medidas ahí.

### Medidas base

```dax
-- Total usuarios en el dataset
Total Users =
COUNTROWS(unified_dataset)

-- Usuarios con cobertura completa (3 fuentes)
Full Coverage Users =
CALCULATE(
    COUNTROWS(unified_dataset),
    unified_dataset[source_count] = 3
)

-- % cobertura completa
Full Coverage % =
DIVIDE([Full Coverage Users], [Total Users], 0)

-- Revenue promedio por usuario
Avg App Revenue =
AVERAGEX(
    FILTER(unified_dataset, unified_dataset[app_total_revenue] > 0),
    unified_dataset[app_total_revenue]
)

-- LTV promedio
Avg Lifetime Revenue =
AVERAGE(unified_dataset[billing_lifetime_revenue])

-- Minutos de streaming promedio
Avg Streaming Minutes =
AVERAGE(unified_dataset[stream_total_minutes])

-- Tasa de churn risk
Churn Risk Rate =
DIVIDE(
    CALCULATE(COUNTROWS(unified_dataset), unified_dataset[billing_churn_risk] = 1),
    [Total Users],
    0
)

-- % power users
Power User Rate =
DIVIDE(
    CALCULATE(COUNTROWS(unified_dataset), unified_dataset[stream_is_power_user] = 1),
    [Total Users],
    0
)

-- Revenue total
Total Revenue =
SUMX(
    unified_dataset,
    unified_dataset[app_total_revenue]
)
```

### Medidas de comparación de segmentos

```dax
-- LTV de usuarios high-value
High Value LTV =
CALCULATE(
    AVERAGE(unified_dataset[billing_lifetime_revenue]),
    unified_dataset[billing_is_high_value] = 1
)

-- LTV de usuarios standard
Standard LTV =
CALCULATE(
    AVERAGE(unified_dataset[billing_lifetime_revenue]),
    unified_dataset[billing_is_high_value] = 0
)

-- Delta LTV entre segmentos
LTV Delta % =
DIVIDE(
    [High Value LTV] - [Standard LTV],
    [Standard LTV],
    0
)

-- Streaming de power users
Power User Avg Minutes =
CALCULATE(
    AVERAGE(unified_dataset[stream_total_minutes]),
    unified_dataset[stream_is_power_user] = 1
)

-- Conversion rate promedio
Avg Conversion Rate =
AVERAGE(unified_dataset[app_conversion_rate])
```

### Medidas de calidad del pipeline

```dax
-- Score de completeness (source_count nunca nulo)
Completeness Score =
DIVIDE(
    CALCULATE(COUNTROWS(unified_dataset), NOT ISBLANK(unified_dataset[source_count])),
    [Total Users],
    0
)

-- Score de uniqueness
Uniqueness Score =
DIVIDE(
    DISTINCTCOUNT(unified_dataset[user_id]),
    [Total Users],
    0
)

-- Score de consistency
Consistency Score =
DIVIDE(
    CALCULATE(
        COUNTROWS(unified_dataset),
        unified_dataset[source_count] >= 1 && unified_dataset[source_count] <= 3
    ),
    [Total Users],
    0
)

-- Overall quality score
Overall Quality Score =
DIVIDE(
    [Completeness Score] + [Uniqueness Score] + [Consistency Score],
    3,
    0
)
```

---

## Columnas calculadas

```dax
-- Etiqueta de cobertura de fuentes
Source Label =
SWITCH(
    unified_dataset[source_count],
    1, "Single Source",
    2, "Two Sources",
    3, "Full Coverage",
    "Unknown"
)

-- Segmento de usuario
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

-- Tier de revenue por usuario
Revenue Tier =
SWITCH(
    TRUE(),
    ISBLANK(unified_dataset[app_total_revenue]),       "No Purchase",
    unified_dataset[app_total_revenue] = 0,            "Free",
    unified_dataset[app_total_revenue] <= 9.99,        "Low",
    unified_dataset[app_total_revenue] <= 49.99,       "Medium",
    unified_dataset[app_total_revenue] <= 199.99,      "High",
                                                       "Premium"
)
```

---

## Páginas del reporte

### Página 1 — Pipeline Overview

**Propósito:** Vista ejecutiva del estado del pipeline y cobertura de datos.

| Visual | Tipo | Campos | Posición |
|---|---|---|---|
| KPI — Total Users | Card | `[Total Users]` | Top row |
| KPI — Full Coverage | Card | `[Full Coverage Users]` + `[Full Coverage %]` | Top row |
| KPI — Overall Quality | Card | `[Overall Quality Score]` (formato %) | Top row |
| KPI — Avg LTV | Card | `[Avg Lifetime Revenue]` | Top row |
| Source Coverage | Donut chart | `source_count` (legend) · Count of users | Center-left |
| User Segments | Treemap | `User Segment` · `[Total Users]` | Center-right |
| ETL Run Info | Table | `etl_run_id`, `etl_processed_at`, `[Total Users]` | Bottom |

**Filtros de página:** `etl_run_id` slicer (permite comparar ejecuciones)

---

### Página 2 — Revenue & Monetization

**Propósito:** Análisis de revenue de App Store y patrones de monetización.

| Visual | Tipo | Campos | Posición |
|---|---|---|---|
| KPI — Total Revenue | Card | `[Total Revenue]` | Top row |
| KPI — Avg Revenue | Card | `[Avg App Revenue]` | Top row |
| KPI — Conversion Rate | Card | `[Avg Conversion Rate]` (formato %) | Top row |
| Revenue by Plan | Bar chart | `billing_plan_type` (axis) · `[Avg App Revenue]` (value) | Left |
| Revenue by Device | Bar chart | `app_primary_device` (axis) · `[Total Revenue]` (value) | Right |
| Revenue Distribution | Histogram | `app_total_revenue` (bins: 20) | Center |
| Revenue Tier Breakdown | Donut | `Revenue Tier` · `[Total Users]` | Bottom-left |
| Conversion by Device × Plan | Matrix | `app_primary_device` (rows) · `billing_plan_type` (cols) · `[Avg Conversion Rate]` | Bottom-right |

**Filtros de página:** `billing_plan_type` · `app_primary_device` · `app_primary_country`

---

### Página 3 — Streaming Engagement

**Propósito:** Comportamiento de usuarios en Apple Music, Podcasts y Radio.

| Visual | Tipo | Campos | Posición |
|---|---|---|---|
| KPI — Avg Minutes | Card | `[Avg Streaming Minutes]` | Top row |
| KPI — Power User Rate | Card | `[Power User Rate]` (formato %) | Top row |
| KPI — Completion Rate | Card | `AVERAGE(stream_completion_rate)` | Top row |
| Minutes by Content | Bar chart | `stream_primary_content` · `[Avg Streaming Minutes]` | Left |
| Power vs Regular | 100% Stacked bar | `stream_primary_content` · `stream_is_power_user` | Right |
| Streaming vs Revenue | Scatter | `stream_total_minutes` (X) · `app_total_revenue` (Y) · `stream_is_power_user` (legend) | Center |
| Engagement Distribution | Histogram | `stream_completion_rate` | Bottom-left |
| Skip Rate by Content | Bar chart | `stream_primary_content` · `AVERAGE(stream_avg_skip)` | Bottom-right |

**Filtros de página:** `stream_primary_content` · `stream_is_power_user` (toggle) · `app_primary_device`

---

### Página 4 — Subscription & Churn Risk

**Propósito:** Salud de la base de suscriptores y predicción de churn.

| Visual | Tipo | Campos | Posición |
|---|---|---|---|
| KPI — Churn Risk Rate | Card | `[Churn Risk Rate]` (formato %) · color condicional: rojo si >20% | Top row |
| KPI — Avg LTV | Card | `[Avg Lifetime Revenue]` | Top row |
| KPI — Avg Months | Card | `AVERAGE(billing_months_subscribed)` | Top row |
| Churn Risk by Content | Bar chart | `stream_primary_content` · `[Churn Risk Rate]` · línea ref. 20% | Left |
| LTV by Plan | Bar chart | `billing_plan_type` · `[High Value LTV]` vs `[Standard LTV]` (clustered) | Right |
| Risk Distribution | Donut | `billing_churn_risk` · Count | Center-left |
| Months Distribution | Histogram | `billing_months_subscribed` | Center-right |
| At-Risk Users Table | Table | `user_id` · `billing_plan_type` · `billing_lifetime_revenue` · `billing_months_subscribed` · `stream_primary_content` | Bottom |

**Filtros de página:** `billing_plan_type` · `billing_churn_risk` toggle · `billing_payment_method`

---

### Página 5 — User Segmentation

**Propósito:** Perfiles de segmentos para decisiones de targeting.

| Visual | Tipo | Campos | Posición |
|---|---|---|---|
| Segment Distribution | Donut | `User Segment` · `[Total Users]` | Top-left |
| Segment KPIs | Matrix | `User Segment` (rows) · `[Avg App Revenue]`, `[Avg Streaming Minutes]`, `[Avg Lifetime Revenue]`, `[Churn Risk Rate]` (cols) | Top-right |
| Segment Radar | Radar / Spider | `User Segment` · 4 normalized metrics | Center |
| High-Value vs Standard | Clustered bar | Segment · Revenue, Streaming, LTV side by side | Bottom-left |
| Champions Table | Table filtrada | Filtro: `User Segment = "Champion"` · columnas clave | Bottom-right |

**Filtros de página:** `User Segment` slicer · `billing_plan_type` · `source_count`

---

## Configuración de formato

### Paleta de colores
```
Primario    #0071e3   (Apple Blue)
Secundario  #34aadc   (Teal)
Acento      #5ac8fa   (Sky Blue)
Positivo    #30d158   (Green)
Alerta      #ff9f0a   (Orange)
Negativo    #ff453a   (Red)
Fondo       #f5f5f7   (Light Gray)
Texto       #1d1d1f   (Dark)
```

### Formato de medidas
| Medida | Formato |
|---|---|
| Revenue, LTV | `$#,##0.00` |
| Rates, percentages | `0.0%` |
| Counts, users | `#,##0` |
| Minutes | `#,##0.0 "min"` |
| Quality scores | `0.00%` |

### Tema recomendado
- Fondo de página: `#f5f5f7`
- Fondo de visuales: `White` con borde `#d2d2d7` y radio 8px
- Fuente: Segoe UI (default Power BI) o San Francisco si disponible
- Header del reporte: rectángulo `#1d1d1f` con texto blanco

### Tooltips enriquecidos
Crear una página de tooltip llamada `Tooltip_User` con:
- `user_id`
- `source_count` + `Source Label`
- `app_total_revenue`
- `stream_total_minutes`
- `billing_lifetime_revenue`
- `User Segment`

Aplicar como tooltip personalizado en todos los visuales que usen `user_id`.

---

## Navegación entre páginas

Agregar botones de navegación en la esquina superior derecha de cada página:

```
[Pipeline Overview] [Revenue] [Streaming] [Subscriptions] [Segments]
```

Usar `Insert → Buttons → Navigator` o botones con acción `Page Navigation`.

---

## Publicación en Power BI Service

1. `File → Publish → Power BI Service`
2. Seleccionar workspace: `Apple Decision Intelligence Portfolio`
3. Activar `Scheduled Refresh` si el CSV/Parquet está en SharePoint o OneDrive
4. Configurar RLS (Row Level Security) si se requiere segmentación por región

---

*Power BI Specification — Case 05 ETL Pipeline · Israel Gómez Millán · igm4487@gmail.com*

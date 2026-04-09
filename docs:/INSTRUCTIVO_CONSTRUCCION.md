# INSTRUCTIVO DE CONSTRUCCIÓN — Dashboards
## Case 05: Automated ETL Pipeline — Apple Product Signals Unification
### Para uso interno y capacitación de personal

**Author:** Israel Gómez Millán · igm4487@gmail.com · [linkedin.com/in/igm4487](https://linkedin.com/in/igm4487)  
**Versión:** 1.0 · **Fecha:** 2024  
**Audiencia:** Analistas BI · Desarrolladores de datos · Personal en capacitación

---

## Propósito de este documento

Este instructivo explica **cómo se construyó cada dashboard desde cero**: cada decisión de diseño, cada línea de código relevante, cada visual de Power BI y por qué se eligió. Al terminar de leerlo, el lector debe ser capaz de replicar ambos dashboards en un entorno diferente sin consultar ningún otro documento.

---

## Índice

**Parte I — Dashboard Streamlit**
1. [Arquitectura del archivo dashboard.py](#1-arquitectura-del-archivo-dashboardpy)
2. [Configuración inicial: page config y CSS global](#2-configuración-inicial)
3. [Sistema de caché y funciones de carga](#3-sistema-de-caché-y-funciones-de-carga)
4. [Sidebar: construcción y lógica](#4-sidebar)
5. [Header y verificación de base de datos](#5-header-y-verificación-de-base-de-datos)
6. [KPIs superiores](#6-kpis-superiores)
7. [Tab 1 — Stage 1: Extract](#7-tab-1--stage-1-extract)
8. [Tab 1 — Stage 2: Transform](#8-tab-1--stage-2-transform)
9. [Tab 1 — Stage 3: Load y Log Viewer](#9-tab-1--stage-3-load-y-log-viewer)
10. [Tab 1 — Stage 4: Validate](#10-tab-1--stage-4-validate)
11. [Tab 2 — Filtros y KPIs dinámicos](#11-tab-2--filtros-y-kpis-dinámicos)
12. [Tab 2 — Gráficas de análisis](#12-tab-2--gráficas-de-análisis)
13. [Tab 2 — Comparación de segmentos](#13-tab-2--comparación-de-segmentos)

**Parte II — Dashboard Power BI**
14. [Estrategia de diseño y estructura del reporte](#14-estrategia-de-diseño)
15. [Conexión y preparación de datos](#15-conexión-y-preparación-de-datos)
16. [Construcción de medidas DAX](#16-construcción-de-medidas-dax)
17. [Columnas calculadas](#17-columnas-calculadas)
18. [Página 1 — Pipeline Overview](#18-página-1--pipeline-overview)
19. [Página 2 — Revenue & Monetization](#19-página-2--revenue--monetization)
20. [Página 3 — Streaming Engagement](#20-página-3--streaming-engagement)
21. [Página 4 — Subscription & Churn Risk](#21-página-4--subscription--churn-risk)
22. [Página 5 — User Segmentation](#22-página-5--user-segmentation)
23. [Formato global y tema](#23-formato-global-y-tema)
24. [Navegación entre páginas](#24-navegación-entre-páginas)

**Parte III — Gobierno de construcción**
25. [Lista de verificación antes de publicar](#25-lista-de-verificación-antes-de-publicar)
26. [Cómo extender los dashboards](#26-cómo-extender-los-dashboards)

---

# PARTE I — DASHBOARD STREAMLIT

## 1. Arquitectura del archivo dashboard.py

El archivo tiene **siete bloques funcionales** en orden secuencial. Este orden importa — Streamlit ejecuta el archivo de arriba a abajo en cada interacción del usuario.

```
dashboard.py
│
├── BLOQUE 1 — Imports y constantes
│   └── Paleta de colores, paths, umbrales
│
├── BLOQUE 2 — CSS global
│   └── st.markdown() con estilos HTML/CSS
│
├── BLOQUE 3 — Funciones de datos (@st.cache_data)
│   ├── load_source()       → carga tabla SQLite
│   ├── load_sql_query()    → lee archivo .sql
│   ├── run_extraction()    → ejecuta los 3 SQL files
│   ├── run_transform()     → transforma y unifica
│   └── compute_quality()  → calcula 5 dimensiones
│
├── BLOQUE 4 — Sidebar
│   └── Configuración, info, botón Run Pipeline
│
├── BLOQUE 5 — Header + verificación de DB + carga de datos
│   └── st.markdown() header · Path check · spinner
│
├── BLOQUE 6 — KPIs superiores
│   └── st.columns(5) con st.metric()
│
└── BLOQUE 7 — Tabs
    ├── Tab 1: Pipeline Monitor (Stages 1-4)
    └── Tab 2: Unified Analysis
```

### Por qué esta arquitectura

- **Funciones separadas con @st.cache_data:** Streamlit re-ejecuta todo el archivo en cada interacción. Sin caché, las queries SQL se ejecutarían con cada clic. El caché garantiza que los datos se cargan una sola vez.
- **Sidebar primero:** el sidebar se renderiza antes que el contenido principal, lo que permite que sus controles estén disponibles cuando se construyen los tabs.
- **Verificación de DB antes de cargar datos:** si el archivo SQLite no existe, el dashboard muestra un error claro y detiene la ejecución con `st.stop()` — evita errores crípticos de Python más adelante.

---

## 2. Configuración inicial

### Page config

```python
st.set_page_config(
    page_title="ETL Pipeline — Apple Signals",
    page_icon="🔄",
    layout="wide",
    initial_sidebar_state="expanded",
)
```

**Cada parámetro:**

| Parámetro | Valor elegido | Por qué |
|---|---|---|
| `page_title` | "ETL Pipeline — Apple Signals" | Aparece en la pestaña del navegador |
| `page_icon` | "🔄" | Emoji visible en la pestaña — comunica el propósito |
| `layout` | "wide" | Usa todo el ancho de la pantalla — esencial para dashboards |
| `initial_sidebar_state` | "expanded" | El sidebar se muestra abierto al cargar |

**Regla crítica:** `st.set_page_config()` debe ser el **primer comando de Streamlit** en el archivo. Si hay cualquier otro `st.*` antes, se lanzará un error.

### Paleta de colores

```python
APPLE_BLUE   = "#0071e3"
APPLE_TEAL   = "#34aadc"
APPLE_SKY    = "#5ac8fa"
APPLE_GREEN  = "#30d158"
APPLE_ORANGE = "#ff9f0a"
APPLE_RED    = "#ff453a"
APPLE_DARK   = "#1d1d1f"
APPLE_GRAY   = "#6e6e73"
APPLE_LIGHT  = "#f5f5f7"

PALETTE = [APPLE_BLUE, APPLE_TEAL, APPLE_SKY,
           APPLE_GREEN, APPLE_ORANGE, APPLE_RED]
```

**Por qué definir colores como constantes:**
- Se referencian en +20 lugares del código
- Si Apple cambia su identidad visual, el cambio se hace en un solo lugar
- La lista `PALETTE` se pasa directamente a Plotly como `color_discrete_sequence`

### CSS global

El CSS se inyecta una sola vez con `st.markdown(..., unsafe_allow_html=True)`. Los selectores más importantes:

```css
/* Fondo de la app */
.stApp { background-color: #f5f5f7; }

/* Sidebar oscuro */
[data-testid="stSidebar"] { background-color: #1d1d1f; }

/* Métricas con tarjeta */
[data-testid="metric-container"] {
    background: white;
    border: 1px solid #d2d2d7;
    border-radius: 12px;
    padding: 16px 20px;
}
```

**Cómo encontrar los selectores correctos:**
Streamlit usa atributos `data-testid` para sus componentes internos. Para encontrar el selector correcto de cualquier elemento, usar las DevTools del navegador (F12 → Inspector → click en el elemento).

**Clases custom definidas:**

| Clase | Uso | Cómo se aplica |
|---|---|---|
| `.section-header` | Títulos de sección con línea azul | `st.markdown('<p class="section-header">...</p>', unsafe_allow_html=True)` |
| `.stage-card` | Tarjeta de etapa con borde izquierdo | Ídem |
| `.log-box` | Terminal oscuro para logs | Ídem |
| `.badge-pass/fail` | Insignia de resultado de calidad | Ídem |

---

## 3. Sistema de caché y funciones de carga

### Decorador @st.cache_data

```python
@st.cache_data
def load_source(table: str) -> pd.DataFrame:
    conn = sqlite3.connect(DB_PATH)
    df = pd.read_sql(f"SELECT * FROM {table}", conn)
    conn.close()
    return df
```

**Cómo funciona el caché:**
La primera vez que se llama `load_source("app_store_events")`, Streamlit ejecuta la función y guarda el resultado. Las siguientes llamadas con el mismo argumento devuelven el resultado guardado sin ejecutar la función de nuevo.

**Cuándo se invalida el caché:**
- Cuando el código de la función cambia
- Cuando se llama `st.cache_data.clear()`
- Cuando el usuario hace clic en "▶ Run Pipeline" (el botón llama `st.rerun()`)

### Función run_transform()

Esta función replica la lógica de `ETLPipeline.transform()` pero directamente en el dashboard. Se eligió esto en lugar de importar la clase para evitar efectos secundarios como la creación de archivos de log durante el renderizado del dashboard.

```python
@st.cache_data
def run_transform(extracted: dict) -> pd.DataFrame:
    # App Store
    df_app = extracted["app_store"].copy()
    df_app["revenue_usd"] = df_app["revenue_usd"].clip(upper=REVENUE_CAP)
    ...
    app_sum = df_app.groupby("user_id").agg(...).reset_index()

    # Streaming, Billing
    ...

    # Outer join — preserva todos los usuarios
    unified = (
        app_sum
        .merge(str_sum, on="user_id", how="outer")
        .merge(bil_sum, on="user_id", how="outer")
    )
    return unified
```

**Nota sobre el argumento `extracted: dict`:**
`@st.cache_data` serializa los argumentos para crear la clave de caché. Los diccionarios de DataFrames son serializables, pero si el DataFrame tiene columnas con tipos complejos (e.g., `object` con listas), puede fallar. La solución es asegurarse de que los DataFrames tengan tipos simples antes de pasarlos.

---

## 4. Sidebar

```python
with st.sidebar:
    st.markdown("## 🔄 ETL Pipeline")
    st.markdown("**Case 05 — Decision Intelligence**")
    st.markdown("---")
    ...
    run_btn = st.button("▶  Run Pipeline",
                        use_container_width=True,
                        type="primary")
```

**Patrón `with st.sidebar:`:**
Todo lo que se agregue dentro del bloque `with st.sidebar:` aparece en el panel lateral izquierdo. Es el patrón estándar de Streamlit para sidebars.

**Botón Run Pipeline:**

```python
run_btn = st.button("▶  Run Pipeline",
                    use_container_width=True,
                    type="primary")
```

El botón devuelve `True` solo en el frame en que fue clickeado. Para usarlo para limpiar el caché y re-ejecutar el pipeline:

```python
if run_btn:
    st.cache_data.clear()
    st.rerun()
```

**`use_container_width=True`:** hace que el botón ocupe todo el ancho del sidebar — mejor UX en paneles laterales.

**`type="primary"`:** aplica el estilo de botón primario de Streamlit (azul por default) — comunica que es la acción principal.

---

## 5. Header y verificación de base de datos

### Header con HTML

```python
st.markdown(
    f'<div style="background:{APPLE_DARK};padding:24px 28px;'
    f'border-radius:14px;margin-bottom:20px">'
    f'<h1 style="color:white;margin:0;font-size:1.6rem">'
    f'🔄 Automated ETL Pipeline</h1>'
    f'<p style="color:{APPLE_GRAY};margin:4px 0 0 0;font-size:0.9rem">'
    f'Apple Product Signals Unification</p>'
    f'</div>',
    unsafe_allow_html=True
)
```

**Por qué HTML en lugar de `st.title()`:**
`st.title()` no permite control de color de fondo, padding ni border-radius. Para el header estilizado de un dashboard profesional, HTML inline es la única opción en Streamlit.

**Alternativa más simple (sin estilo):**
```python
st.title("🔄 Automated ETL Pipeline")
st.caption("Apple Product Signals Unification")
```

### Verificación de DB

```python
if not Path(DB_PATH).exists():
    st.error(
        "Database not found. Run `python generate_data.py --n 10000` first.",
        icon="🚨"
    )
    st.stop()
```

**`st.stop()`:** detiene la ejecución del script en ese punto. Sin esto, el código siguiente intentaría conectarse a una BD inexistente y lanzaría un error críptico de Python. Siempre usar `st.stop()` después de mostrar mensajes de error críticos.

---

## 6. KPIs superiores

```python
k1, k2, k3, k4, k5 = st.columns(5)
k1.metric("Total Raw Records", f"{total_raw:,}")
k2.metric("Unified Users",     f"{len(unified):,}")
k3.metric("Features per User", f"{len(unified.columns)}")
k4.metric("Full Coverage Users", f"{(unified['source_count']==3).sum():,}")
k5.metric("Quality Score",
          f"{quality['Overall']*100:.1f}%",
          delta="✓ APPROVED" if quality["passed"] else "✗ FAILED")
```

**`st.columns(5)`:** divide el ancho disponible en 5 columnas iguales. Devuelve una lista de objetos column. Cada column acepta los mismos métodos que el objeto `st` principal.

**`st.metric(label, value, delta)`:**
- `label`: texto pequeño encima del número
- `value`: el número principal (string o número)
- `delta`: texto secundario debajo — verde si es positivo, rojo si es negativo, gris si es string

**Por qué `f"{total_raw:,}"`:** el especificador `,` en f-strings agrega separadores de miles (1,000 en lugar de 1000). Siempre usar para números grandes en dashboards.

---

## 7. Tab 1 — Stage 1: Extract

### Creación de tabs

```python
tab1, tab2 = st.tabs(["🔄  Pipeline Monitor", "📊  Unified Analysis"])

with tab1:
    # Todo el contenido del Tab 1 va aquí
    ...

with tab2:
    # Todo el contenido del Tab 2 va aquí
    ...
```

**Patrón `with tab:`:** igual que con el sidebar. Todo lo que se agrega dentro del bloque `with tab1:` aparece en ese tab.

### Tarjetas de stage con HTML

```python
st.markdown(
    f'<div class="stage-card stage-card-ok">'
    f'<b>App Store Events</b><br>'
    f'<span style="font-size:1.5rem;color:{APPLE_BLUE};font-weight:700">'
    f'{n_app:,}</span>'
    f' <span style="color:{APPLE_GRAY};font-size:0.8rem">rows extracted</span><br>'
    f'<span style="color:{APPLE_ORANGE};font-size:0.8rem">'
    f'⚠ {dupes:,} duplicates removed</span>'
    f'</div>',
    unsafe_allow_html=True)
```

**Por qué no usar `st.metric()` aquí:**
Las tarjetas de stage tienen información multi-línea (anomalías detectadas + técnicas SQL usadas) que no cabe en el formato simple de `st.metric()`. HTML permite control total del layout.

**Cómo calcular los valores de las tarjetas:**

```python
# Duplicados: diferencia entre raw y extraído
n_raw_app = len(raw["app_store"])
n_app     = len(extracted["app_store"])
dupes     = n_raw_app - n_app

# Clock-skew: campo audit en el SQL extraído
skew = extracted["streaming"]["clock_skew_corrected"].sum()

# Montos corregidos: campo audit en el SQL extraído
amt_c = extracted["billing"]["amount_corrected"].sum()
```

Estos valores vienen directamente de las columnas de audit que el SQL inyecta (`clock_skew_corrected`, `amount_corrected`). Si se modifica el SQL y se elimina una columna de audit, actualizar esta lógica.

### Gráfica: Revenue Tiers (Plotly Express)

```python
fig = px.bar(
    tier,                           # DataFrame con columnas 'tier' y 'count'
    x="tier",
    y="count",
    color="tier",                   # Color diferente por tier
    color_discrete_sequence=PALETTE,
    title="App Store — Revenue Tiers (SQL CASE WHEN)",
    template="plotly_white"         # Fondo blanco
)
fig.update_layout(
    showlegend=False,               # Leyenda redundante — la coloreamos en el eje
    height=300,
    plot_bgcolor="white",
    paper_bgcolor="white",          # Sin fondo gris del contenedor
    title_font_color=APPLE_DARK
)
fig.update_traces(marker_line_width=0)  # Sin borde en las barras
st.plotly_chart(fig, use_container_width=True)
```

**`template="plotly_white"`:** aplica el tema blanco de Plotly como base. Sobre ese tema, `update_layout()` ajusta los detalles específicos.

**`use_container_width=True`:** hace que la gráfica ocupe todo el ancho de la columna. Siempre usar en dashboards — sin esto, la gráfica tiene un ancho fijo que no responde al tamaño de pantalla.

**`fig.update_traces(marker_line_width=0)`:** elimina el borde negro fino que Plotly agrega por default a las barras. Para un estilo limpio Apple, sin bordes.

---

## 8. Tab 1 — Stage 2: Transform

### Métricas con delta

```python
t1.metric("Revenue Outliers Capped",
          f"{rev_out:,}",
          delta=f">${REVENUE_CAP:.0f} USD")
```

El parámetro `delta` en `st.metric()` muestra texto secundario. Por default, Streamlit lo colorea verde si es positivo y rojo si es negativo. Para mostrar texto neutro (sin color semántico), pasar un string en lugar de un número.

### Cómo calcular outliers desde el raw:

```python
rev_out = int(
    (raw["app_store"]["revenue_usd"].fillna(0) > REVENUE_CAP).sum()
)
```

**`fillna(0)`:** los nulos no son outliers — deben excluirse del conteo. `fillna(0)` los convierte a 0 antes de comparar con el cap.

---

## 9. Tab 1 — Stage 3: Load y Log Viewer

### Detectar archivos generados

```python
pq_path  = list(Path("output").glob("*.parquet"))
pq_size  = sum(p.stat().st_size for p in pq_path) / 1024
```

**`Path.glob("*.parquet")`:** devuelve todos los archivos .parquet en el directorio `output/`. Si hay múltiples ejecuciones, suma todos los tamaños.

**`p.stat().st_size`:** tamaño del archivo en bytes. Dividir entre 1024 para KB.

### Log viewer con colores

```python
log_lines = latest_log.read_text(encoding="utf-8").strip().split("\n")
colored = []
for line in log_lines[-40:]:  # Solo las últimas 40 líneas
    if "WARNING" in line:
        colored.append(f'<span style="color:{APPLE_ORANGE}">{line}</span>')
    elif "ERROR" in line:
        colored.append(f'<span style="color:{APPLE_RED}">{line}</span>')
    elif "APPROVED" in line or "complete" in line.lower():
        colored.append(f'<span style="color:{APPLE_GREEN}">{line}</span>')
    else:
        colored.append(f'<span style="color:#a8a8b3">{line}</span>')

st.markdown(
    f'<div class="log-box">{"<br>".join(colored)}</div>',
    unsafe_allow_html=True
)
```

**Por qué `log_lines[-40:]`:** mostrar el log completo puede ser muy largo. Las últimas 40 líneas capturan siempre el resultado final del pipeline, que es lo más relevante para el usuario.

**Por qué `<br>` en lugar de saltos de línea:** dentro de un div HTML, los saltos de línea `\n` no se renderizan. Se debe usar `<br>` para separar líneas dentro de un `st.markdown()` con HTML.

### Expander

```python
with st.expander("📋 Latest Pipeline Log", expanded=False):
    # Contenido del log aquí
```

**`expanded=False`:** el expander inicia cerrado — el log es contenido secundario que el usuario consulta on-demand. Para contenido que siempre debe estar visible, usar `expanded=True`.

---

## 10. Tab 1 — Stage 4: Validate

### Gauge con Plotly Graph Objects

```python
fig_gauge = go.Figure(go.Indicator(
    mode="gauge+number",
    value=overall,
    number={"suffix": "%", "font": {"size": 36, "color": APPLE_BLUE}},
    gauge={
        "axis": {"range": [85, 100]},
        "bar":  {"color": APPLE_BLUE},
        "steps": [
            {"range": [85, 98],  "color": "#ffeee8"},  # Zona roja suave
            {"range": [98, 100], "color": "#eaf9ee"},  # Zona verde suave
        ],
        "threshold": {
            "line": {"color": APPLE_GREEN, "width": 3},
            "thickness": 0.8,
            "value": 98              # Línea en el umbral del 98%
        },
    },
    title={"text": status_text, "font": {"color": status_color, "size": 13}},
))
```

**`go.Indicator`:** componente de Plotly Graph Objects (nivel más bajo que Plotly Express) que permite crear gauges, velocímetros y KPI displays.

**`mode="gauge+number"`:** muestra tanto el velocímetro como el número en el centro. Otras opciones: `"gauge"`, `"number"`, `"delta"`, `"number+delta"`.

**`"axis": {"range": [85, 100]}`:** el gauge no empieza en 0 — empieza en 85% para que la zona de variación sea visible. Un gauge de 0-100% comprimiría toda la variación relevante en el extremo derecho.

### Barra horizontal de dimensiones

```python
fig_q = go.Figure()
colors_q = [APPLE_GREEN if v >= 98 else APPLE_RED for v in scores_vals]

fig_q.add_trace(go.Bar(
    x=scores_vals,
    y=dims,
    orientation="h",                # Barras horizontales
    marker_color=colors_q,
    text=[f"{v:.2f}%" for v in scores_vals],
    textposition="outside",         # Número a la derecha de la barra
))
fig_q.add_vline(
    x=98,
    line_dash="dash",
    line_color=APPLE_GRAY,
    annotation_text="98% threshold",
    annotation_position="top right"
)
```

**`orientation="h"`:** barras horizontales — más legibles cuando las etiquetas del eje Y son palabras largas como "Completeness", "Uniqueness".

**`add_vline()`:** agrega una línea vertical en x=98. Con `annotation_text` se puede agregar una etiqueta directamente sobre la línea.

---

## 11. Tab 2 — Filtros y KPIs dinámicos

### Filtros con selectbox

```python
fc1, fc2, fc3 = st.columns(3)
with fc1:
    source_filter = st.selectbox(
        "Source Coverage",
        ["All Users", "All 3 Sources", "App Store only",
         "Streaming only", "Billing only"]
    )
```

**`st.selectbox(label, options)`:** dropdown de selección única. El valor seleccionado se guarda en `source_filter` y está disponible inmediatamente para filtrar el DataFrame.

### Lógica de filtros

```python
df = unified.copy()  # Siempre partir del dataset completo

if source_filter == "All 3 Sources":
    df = df[df["source_count"] == 3]
elif source_filter == "App Store only":
    df = df[df["in_app_store"] == 1]
# ... etc

if plan_filter != "All Plans":
    df = df[df["billing_plan_type"] == plan_filter]

if device_filter != "All Devices":
    df = df[df["app_primary_device"] == device_filter]
```

**`unified.copy()`:** siempre partir de una copia del dataset original. Sin `.copy()`, los filtros modificarían `unified` directamente y cada nueva selección partiría de un dataset ya filtrado.

**Filtros encadenados:** los tres filtros se aplican secuencialmente sobre el mismo DataFrame `df`. El orden importa si hay columnas que dependen entre sí — aplicar siempre el filtro más restrictivo primero.

### Caption de usuarios activos

```python
st.caption(f"Showing **{len(df):,}** users after filters")
```

**`st.caption()`:** texto pequeño gris — ideal para información secundaria como conteos de registros. Soporta Markdown (los `**` hacen el número en negrita).

### KPIs condicionales

```python
ua1.metric("Avg App Revenue",
    f"${df['app_total_revenue'].mean():.2f}"
    if df['app_total_revenue'].notna().any()
    else "N/A")
```

**Por qué el condicional:** si el filtro activo no tiene usuarios con datos de App Store, `df['app_total_revenue'].mean()` devuelve `NaN` — lo que se mostraría como "nan" en el dashboard. El condicional muestra "N/A" cuando no hay datos.

---

## 12. Tab 2 — Gráficas de análisis

### Scatter: Revenue vs Streaming

```python
full = df[df["source_count"] == 3].dropna(
    subset=["stream_total_minutes", "app_total_revenue"]
)

if len(full) > 10:  # Guard: mínimo de puntos para scatter útil
    full["user_type"] = full["stream_is_power_user"].map(
        {1: "Power User", 0: "Regular User"}
    )
    fig5 = px.scatter(
        full,
        x="stream_total_minutes",
        y="app_total_revenue",
        color="user_type",
        color_discrete_map={
            "Power User":   APPLE_ORANGE,
            "Regular User": APPLE_BLUE
        },
        opacity=0.55,               # Transparencia para ver densidad
        size_max=8,
    )
```

**`dropna(subset=[...])`:** elimina filas donde cualquiera de las columnas especificadas sea NaN. Sin esto, Plotly lanzaría un warning y omitería esos puntos silenciosamente.

**`opacity=0.55`:** en scatters con muchos puntos, la transparencia permite ver dónde se acumulan los puntos (densidad) — información que se pierde con puntos opacos.

**`color_discrete_map` vs `color_discrete_sequence`:** `color_discrete_map` asigna un color específico a cada valor categórico por nombre. `color_discrete_sequence` asigna colores en orden. Usar `color_discrete_map` cuando el significado del color importa (rojo = riesgo, verde = saludable).

### Guard clause para gráficas

```python
if len(full) > 10:
    # Gráfica
else:
    st.info("Not enough users with full coverage for this chart.")
```

**Por qué 10 como mínimo:** un scatter con menos de 10 puntos no comunica ningún patrón estadístico. El número exacto depende del tipo de gráfica — para barras, 2 es suficiente; para scatter, 30+ es ideal.

### Donut chart

```python
fig2 = px.pie(
    risk,
    names="label",
    values="count",
    color="label",
    color_discrete_map=color_map,
    hole=0.45,                      # 0 = pie, >0 = donut
    template="plotly_white"
)
fig2.update_traces(textinfo="percent+label")
```

**`hole=0.45`:** convierte el pie chart en donut. El valor representa el radio del agujero como proporción del radio total. 0.4-0.5 es el rango estándar para donuts.

**`textinfo="percent+label"`:** muestra tanto el porcentaje como la etiqueta dentro de cada sector. Alternativas: `"percent"`, `"label"`, `"value"`, `"none"`.

---

## 13. Tab 2 — Comparación de segmentos

### Lógica de segmentación

```python
hv = df[df["billing_is_high_value"] == 1]  # High-value
lv = df[df["billing_is_high_value"] == 0]  # Standard
```

### Cálculo de delta

```python
for label, (col, agg) in metrics_compare.items():
    if col in df.columns:
        hv_val = hv[col].mean()
        lv_val = lv[col].mean()
        delta  = ((hv_val - lv_val) / lv_val * 100) if lv_val != 0 else 0
        compare_rows.append({
            "Metric"     : label,
            "High-Value" : round(hv_val, 3),
            "Standard"   : round(lv_val, 3),
            "Delta %"    : f"{delta:+.1f}%",
        })
```

**`f"{delta:+.1f}%"`:** el `+` en el especificador de formato siempre muestra el signo (+ para positivos, - para negativos). Útil para deltas donde el signo comunica dirección.

**`if lv_val != 0 else 0`:** protección contra división por cero — si el segmento standard tiene promedio 0 en alguna métrica, el delta sería infinito.

### Gráfica comparativa grouped bar

```python
fig9 = px.bar(
    compare_df.melt(
        id_vars="Metric",
        value_vars=["High-Value", "Standard"],
        var_name="Segment",
        value_name="Value"
    ),
    x="Value", y="Metric",
    color="Segment",
    barmode="group",                # Barras lado a lado
    orientation="h",
)
```

**`df.melt()`:** transforma el DataFrame de formato wide (una columna por segmento) a formato long (una fila por segmento por métrica). Plotly Express necesita formato long para gráficas de múltiples series.

```
# Wide (antes de melt):
Metric          High-Value  Standard
Avg Revenue     45.23       18.92

# Long (después de melt):
Metric          Segment      Value
Avg Revenue     High-Value   45.23
Avg Revenue     Standard     18.92
```

---

# PARTE II — DASHBOARD POWER BI

## 14. Estrategia de diseño

### Por qué 5 páginas

El reporte tiene exactamente una página por dominio de análisis más una página de overview. Esta estructura sigue el principio **"una pregunta de negocio por página"**:

| Página | Pregunta de negocio |
|---|---|
| Pipeline Overview | ¿Está el pipeline funcionando correctamente? |
| Revenue | ¿Cómo y dónde se monetizan los usuarios? |
| Streaming | ¿Cómo consumen contenido y cuál es su engagement? |
| Subscription | ¿Quiénes están en riesgo de cancelar? |
| Segmentation | ¿Cuáles son los perfiles de usuario y cómo diferenciarlos? |

### Tamaño de página

Usar el tamaño estándar de Power BI: **1280 × 720 px** (16:9). Para configurar:
`View → Page View → Actual Size` y luego `Format → Canvas Settings → Width: 1280, Height: 720`

### Fondo de página

Aplicar fondo gris claro a todas las páginas:
`Format → Wallpaper → Color: #f5f5f7 → Transparency: 0%`

---

## 15. Conexión y preparación de datos

### Por qué Parquet sobre CSV

| Criterio | Parquet | CSV |
|---|---|---|
| Tipos de columna | Preservados exactamente | Todo se importa como Text |
| Tamaño del archivo | ~60% más pequeño | Sin compresión |
| Velocidad de carga | Más rápida en archivos grandes | Más lenta |
| Compatibilidad BI | Power BI, Spark, BigQuery | Universal |

**Recomendación:** siempre usar Parquet como fuente primaria. CSV solo como alternativa de emergencia.

### Limpieza en Power Query

Después de conectar, abrir Power Query Editor (`Home → Transform Data`) y aplicar:

**Paso 1 — Eliminar columnas de metadata innecesarias para análisis:**
```
Seleccionar columna → clic derecho → Remove
Columnas a considerar remover: etl_run_id (solo si no se usa para filtrar)
```

**Paso 2 — Renombrar columnas para legibilidad:**
```
app_total_revenue → App Revenue (USD)
stream_total_minutes → Streaming Minutes
billing_lifetime_revenue → Lifetime Revenue
```

**Paso 3 — Crear columna de fecha para filtros temporales:**
Si `app_last_event_date` es texto, convertir:
```
Add Column → Custom Column:
= Date.From([app_last_event_date])
```

**Paso 4 — Cerrar y aplicar:**
`Home → Close & Apply`

---

## 16. Construcción de medidas DAX

### Dónde crear las medidas

Todas las medidas van en la tabla `_Measures`. Para crear esta tabla:
1. `Modeling → New Table`
2. Escribir: `_Measures = {1}` y Enter
3. La tabla aparecerá en el panel Fields con un ícono de calculadora

**Por qué una tabla separada:**
- Mantiene las medidas organizadas y separadas de los datos
- Fácil de encontrar en el panel Fields
- Permite exportar las medidas como grupo

### Orden de creación de medidas

Crear en este orden exacto — algunas medidas referencian a otras:

**Nivel 1 — Medidas base (sin dependencias):**

```dax
Total Users =
COUNTROWS(unified_dataset)
```

```dax
Total Revenue =
SUMX(unified_dataset, unified_dataset[app_total_revenue])
```

```dax
Full Coverage Users =
CALCULATE(
    COUNTROWS(unified_dataset),
    unified_dataset[source_count] = 3
)
```

**Nivel 2 — Medidas derivadas (referencian medidas de nivel 1):**

```dax
Full Coverage % =
DIVIDE([Full Coverage Users], [Total Users], 0)
```

```dax
Churn Risk Rate =
DIVIDE(
    CALCULATE(
        COUNTROWS(unified_dataset),
        unified_dataset[billing_churn_risk] = 1
    ),
    [Total Users],
    0
)
```

**Por qué `DIVIDE()` en lugar de `/`:**
`DIVIDE(numerador, denominador, resultado_alternativo)` maneja automáticamente la división por cero devolviendo el tercer argumento (0 en este caso). Con `/`, una división por cero lanzaría un error en el visual.

**Nivel 3 — Medidas de comparación (referencian medidas de nivel 2):**

```dax
High Value LTV =
CALCULATE(
    AVERAGE(unified_dataset[billing_lifetime_revenue]),
    unified_dataset[billing_is_high_value] = 1
)

Standard LTV =
CALCULATE(
    AVERAGE(unified_dataset[billing_lifetime_revenue]),
    unified_dataset[billing_is_high_value] = 0
)

LTV Delta % =
DIVIDE(
    [High Value LTV] - [Standard LTV],
    [Standard LTV],
    0
)
```

### Medidas de calidad del pipeline

```dax
Overall Quality Score =
DIVIDE(
    [Completeness Score] + [Uniqueness Score] + [Consistency Score],
    3,
    0
)
```

**Formato:** clic derecho en la medida → `Format` → `Percentage` → 2 decimales.

---

## 17. Columnas calculadas

Las columnas calculadas se calculan una vez cuando se carga el modelo y se almacenan en memoria. A diferencia de las medidas, no recalculan con los filtros.

### User Segment — Lógica de decisión

```dax
User Segment =
SWITCH(
    TRUE(),
    unified_dataset[billing_is_high_value] = 1
        && unified_dataset[stream_is_power_user] = 1,   "Champion",
    unified_dataset[billing_is_high_value] = 1
        && unified_dataset[billing_churn_risk] = 1,     "At Risk High-Value",
    unified_dataset[billing_is_high_value] = 1,         "Loyal High-Value",
    unified_dataset[stream_is_power_user] = 1,          "Engaged Standard",
    unified_dataset[billing_churn_risk] = 1,            "Churn Risk",
                                                        "Standard"
)
```

**`SWITCH(TRUE(), condición1, valor1, condición2, valor2, ...)`:**
Evalúa cada condición en orden y devuelve el valor de la primera condición verdadera. Es equivalente a una cadena de `IF/ELSEIF` pero más legible. El `TRUE()` como primer argumento es el patrón estándar para evaluación de condiciones múltiples.

**Orden importa:** las condiciones más específicas van primero. "Champion" (high-value AND power user) debe evaluarse antes que "Loyal High-Value" (high-value solamente), o los Champions serían clasificados como Loyal.

### Revenue Tier

```dax
Revenue Tier =
SWITCH(
    TRUE(),
    ISBLANK(unified_dataset[app_total_revenue]),    "No Purchase",
    unified_dataset[app_total_revenue] = 0,         "Free",
    unified_dataset[app_total_revenue] <= 9.99,     "Low",
    unified_dataset[app_total_revenue] <= 49.99,    "Medium",
    unified_dataset[app_total_revenue] <= 199.99,   "High",
                                                    "Premium"
)
```

**`ISBLANK()`:** verifica si el valor es NULL/blank. En Power BI, NULL y 0 son diferentes — `ISBLANK()` solo detecta NULL, no 0. Por eso se evalúa primero `ISBLANK()` y luego `= 0`.

---

## 18. Página 1 — Pipeline Overview

### Layout de la página

```
┌─────────────────────────────────────────────────────┐
│  HEADER: título + subtítulo                         │
├──────┬──────┬──────┬──────┐                         │
│  KPI │  KPI │  KPI │  KPI │                         │
├──────┴──────┼──────┴──────┤                         │
│  Donut      │  Treemap    │                         │
│  Source     │  User       │                         │
│  Coverage   │  Segments   │                         │
├─────────────┴─────────────┤                         │
│  Table: ETL Run Info      │                         │
└───────────────────────────┘                         │
```

### Cómo construir el header

1. `Insert → Text Box`
2. Escribir el título
3. En el panel Format: `Font: Segoe UI Bold, Size: 18, Color: #1d1d1f`
4. Agregar un segundo Text Box para el subtítulo con `Font: Segoe UI, Size: 11, Color: #6e6e73`
5. Agrupar ambos: `Ctrl+Click` en ambos → `Format → Group`

**Alternativa con fondo:** insertar un rectángulo (`Insert → Shapes → Rectangle`) con color `#1d1d1f`, sin borde, y colocar los Text Box sobre él con color blanco.

### Cards de KPI

1. `Visualizations → Card`
2. Arrastrar la medida al campo `Fields`
3. En `Format → Data label`: Font Segoe UI Bold, Size 28, Color #0071e3
4. En `Format → Category label`: Font Segoe UI, Size 10, Color #6e6e73
5. En `Format → Visual → Background`: Color white, Transparency 0
6. En `Format → Visual → Border`: Color #d2d2d7, Rounded corners: 8px

**Copiar formato entre cards:** seleccionar el card formateado → `Format Painter` (ícono de brocha en Home) → clic en el siguiente card.

### Donut chart: Source Coverage

1. `Visualizations → Pie Chart`
2. Arrastrar `source_count` a `Legend`
3. Arrastrar `[Total Users]` a `Values`
4. En `Format → Slices`: Inner radius: 45 (para donut)
5. En `Format → Detail labels`: On, Content: "Category, Percent"
6. Colores: 1 source = #5ac8fa, 2 sources = #34aadc, 3 sources = #0071e3

### Treemap: User Segments

1. `Visualizations → Treemap`
2. Arrastrar `User Segment` a `Category`
3. Arrastrar `[Total Users]` a `Values`
4. En `Format → Data labels`: On, Font: Segoe UI, Size: 10
5. Colores condicionales: `Format → Colors → fx (conditional formatting)`

---

## 19. Página 2 — Revenue & Monetization

### Matriz: Device × Plan Conversion Rate

La matriz es el visual más valioso de esta página. Pasos para construirla:

1. `Visualizations → Matrix`
2. `Rows`: arrastrar `app_primary_device`
3. `Columns`: arrastrar `billing_plan_type`
4. `Values`: arrastrar `[Avg Conversion Rate]`
5. Formatear valores: `Format → Values → Format: 0.0%`
6. Agregar formato condicional al fondo:
   - `Format → Cell elements → Background color → fx`
   - Style: `Gradient`
   - Color mínimo: White (#ffffff)
   - Color máximo: Apple Blue (#0071e3)
   - Basado en: `[Avg Conversion Rate]`

**Por qué formato condicional:** permite leer el patrón de un vistazo sin necesitar leer cada número. Las celdas más oscuras = mayor conversión.

### Histograma: Revenue Distribution

Power BI no tiene histograma nativo. Dos alternativas:

**Opción A — Bar chart con bins manuales:**
1. Crear columna `Revenue Tier` (ya definida en sección 17)
2. `Visualizations → Clustered Bar Chart`
3. Axis: `Revenue Tier`, Values: `[Total Users]`

**Opción B — Scatter plot como proxy:**
1. `Visualizations → Scatter Chart`
2. X: `app_total_revenue`, Y: `[Total Users]`, Size: `[Total Users]`

---

## 20. Página 3 — Streaming Engagement

### Scatter: Streaming vs Revenue

1. `Visualizations → Scatter Chart`
2. X axis: `stream_total_minutes`
3. Y axis: arrastrar `app_total_revenue` (promedio automático)
4. Legend: `stream_is_power_user`
5. Size: `[Total Users]` (hace los puntos más grandes donde hay más usuarios)
6. Colores: 0 = #0071e3 (regular), 1 = #ff9f0a (power user)

**Por qué scatter en Power BI es diferente a Plotly:**
En Power BI, el scatter agrega los datos por la combinación de X e Y — cada punto representa un grupo de usuarios con el mismo valor en ambos ejes, no un usuario individual. Para scatter de un punto por usuario se necesita un campo de `Details` con `user_id`.

### 100% Stacked Bar: Power vs Regular por Content

1. `Visualizations → 100% Stacked Bar Chart`
2. Y axis: `stream_primary_content`
3. X axis: Count of users
4. Legend: `stream_is_power_user`
5. Cambiar etiquetas: `Format → Y-axis → Values → Rename` (0 → Regular, 1 → Power User)

---

## 21. Página 4 — Subscription & Churn Risk

### Tabla de At-Risk Users

Esta tabla es el deliverable más accionable del reporte — lista exactamente quiénes necesitan intervención.

1. `Visualizations → Table`
2. Agregar columnas: `user_id`, `billing_plan_type`, `billing_lifetime_revenue`, `billing_months_subscribed`, `stream_primary_content`
3. Agregar filtro de página: `billing_churn_risk = 1` AND `billing_is_high_value = 1`
4. Ordenar por `billing_lifetime_revenue` descendente
5. Formatear `billing_lifetime_revenue`: `Format → Values → Format: $#,##0.00`

**Por qué filtrar solo high-value con churn risk:**
Todos los usuarios en riesgo son importantes, pero los high-value son prioridad de negocio — representan el mayor impacto si se pierden. Esta tabla debe ser accionable: idealmente < 50 filas para que un analista pueda revisar cada una.

### Formato condicional en Churn Risk Rate

Para que el KPI cambie de color según el valor:
1. Seleccionar el Card de Churn Risk Rate
2. `Format → Callout value → fx (conditional formatting)`
3. Rules:
   - Si valor < 0.15 → Color: #30d158 (verde)
   - Si valor entre 0.15 y 0.25 → Color: #ff9f0a (naranja)
   - Si valor > 0.25 → Color: #ff453a (rojo)

---

## 22. Página 5 — User Segmentation

### Tabla de KPIs por segmento (Matrix)

1. `Visualizations → Matrix`
2. Rows: `User Segment`
3. Values: `[Avg App Revenue]`, `[Avg Streaming Minutes]`, `[Avg Lifetime Revenue]`, `[Churn Risk Rate]`
4. Subtotals: Off (no tiene sentido promediar los promedios de segmentos)
5. Ordenar por `[Avg Lifetime Revenue]` descendente

**Orden recomendado de segmentos** (de mayor a menor valor):
```
Champion → Loyal High-Value → At Risk High-Value →
Engaged Standard → Churn Risk → Standard
```

Para forzar este orden:
1. Crear una tabla auxiliar `SegmentOrder` con columnas `Segment` y `Order`
2. Relacionar con el modelo
3. Ordenar `User Segment` por la columna `Order`

### Gráfica radar (opcional)

Power BI no tiene radar chart nativo. Para incluirlo:
1. `...` en el panel de visualizaciones → `Get more visuals`
2. Buscar "Radar Chart" by Microsoft
3. Instalar y configurar con las métricas normalizadas

**Normalización necesaria:** las métricas tienen escalas distintas (revenue en USD, streaming en minutos). Antes de plotear, normalizar a escala 0-1 con una columna calculada:

```dax
Revenue Normalized =
DIVIDE(
    unified_dataset[app_total_revenue] - MIN(unified_dataset[app_total_revenue]),
    MAX(unified_dataset[app_total_revenue]) - MIN(unified_dataset[app_total_revenue]),
    0
)
```

---

## 23. Formato global y tema

### Crear tema personalizado

Power BI permite importar un tema JSON. Crear el archivo `apple_theme.json`:

```json
{
  "name": "Apple Decision Intelligence",
  "dataColors": [
    "#0071e3", "#34aadc", "#5ac8fa",
    "#30d158", "#ff9f0a", "#ff453a"
  ],
  "background": "#f5f5f7",
  "foreground": "#1d1d1f",
  "tableAccent": "#0071e3",
  "visualStyles": {
    "*": {
      "*": {
        "fontFamily": [{"value": "Segoe UI"}],
        "fontSize": [{"value": 10}]
      }
    }
  }
}
```

**Importar el tema:**
`View → Themes → Browse for Themes → seleccionar apple_theme.json`

Una vez aplicado, todos los nuevos visuales usarán automáticamente la paleta y la fuente definida.

### Formato de visuales consistente

Para cada visual en todas las páginas, aplicar:

```
Format → General → Background → Color: White, Transparency: 0%
Format → General → Border → Color: #d2d2d7, Rounded corners: 8px
Format → General → Shadow → Off
Format → Title → Font: Segoe UI Bold, Size: 11, Color: #1d1d1f
Format → Title → Background: White
```

**Tip de productividad:** formatear el primer visual completamente, luego usar `Format Painter` para aplicar el mismo formato a todos los demás.

---

## 24. Navegación entre páginas

### Botones de navegación

Para crear la barra de navegación en la parte superior de cada página:

1. `Insert → Buttons → Blank`
2. Escribir el texto del botón (ej. "Pipeline Overview")
3. `Format → Button → Action → Type: Page Navigation → Destination: [página destino]`
4. Estilos:
   - Default: Background #f5f5f7, Font color #6e6e73
   - On hover: Background #0071e3, Font color white
5. Copiar el botón y repetir para cada página
6. Agrupar todos los botones: `Ctrl+A` → `Format → Group`
7. Copiar el grupo a cada página: `Ctrl+C` → ir a la siguiente página → `Ctrl+V`

**Hacer el botón de la página actual destacar:**
En cada página, seleccionar el botón correspondiente y cambiar su estado default a:
`Background: #0071e3, Font color: white`

---

# PARTE III — GOBIERNO DE CONSTRUCCIÓN

## 25. Lista de verificación antes de publicar

### Streamlit

```
□ El dashboard ejecuta sin errores: streamlit run dashboard.py
□ Los datos existen: ls data/apple_signals.db
□ El Quality Score muestra >= 98%
□ Todos los filtros del Tab 2 funcionan sin errores
□ El log viewer muestra el log más reciente
□ El botón "Run Pipeline" en el sidebar ejecuta correctamente
□ Las gráficas no muestran "No data" con los filtros por default (All Users)
□ Se eliminaron prints de debug del código
□ El caché funciona: segunda carga es más rápida que la primera
□ El código pasa syntax check: python -m py_compile dashboard.py
```

### Power BI

```
□ Todos los visuales muestran datos (sin "Data not available")
□ Las medidas DAX no muestran errores (ícono de triángulo amarillo)
□ Los filtros cruzados funcionan entre todos los visuales de cada página
□ El tema Apple está aplicado en todas las páginas
□ Los botones de navegación llevan a la página correcta
□ La tabla de At-Risk Users en Página 4 muestra solo usuarios con churn_risk = 1
□ Los formatos de número son correctos: $ para revenue, % para rates
□ El formato condicional de Churn Risk Rate cambia de color correctamente
□ El reporte no tiene páginas vacías o visuales sin título
□ El archivo .pbix está guardado con nombre: case_05_etl_pipeline_v1.pbix
```

---

## 26. Cómo extender los dashboards

### Agregar una nueva fuente de datos

Si se agrega una cuarta fuente al pipeline (ej. iCloud):

**En Streamlit:**
1. Agregar `load_source("icloud_events")` a `run_extraction()`
2. Agregar las transformaciones correspondientes en `run_transform()`
3. Agregar `in_icloud = unified["icloud_total_..."].notna().astype(int)` al lineage
4. Actualizar `source_count` para incluir la nueva fuente
5. Agregar una tarjeta nueva en Stage 1 — Extract

**En Power BI:**
1. Refrescar la fuente de datos (`Home → Refresh`)
2. Las nuevas columnas aparecerán automáticamente en el panel Fields
3. Crear medidas nuevas en `_Measures`
4. Agregar los nuevos visuales a las páginas existentes o crear una Página 6

### Agregar una nueva gráfica en Streamlit

```python
# Patrón estándar para nueva gráfica
with tab2:
    nueva_col1, nueva_col2 = st.columns(2)
    with nueva_col1:
        # 1. Preparar datos
        data_nueva = df.groupby("columna")["metrica"].mean().reset_index()

        # 2. Guard clause
        if len(data_nueva) >= 2:
            # 3. Crear figura
            fig_nueva = px.bar(
                data_nueva,
                x="columna",
                y="metrica",
                color_discrete_sequence=PALETTE,
                title="Título descriptivo",
                template="plotly_white"
            )
            # 4. Aplicar formato consistente
            fig_nueva.update_layout(
                showlegend=False,
                height=340,
                plot_bgcolor="white",
                paper_bgcolor="white",
                title_font_color=APPLE_DARK
            )
            fig_nueva.update_traces(marker_line_width=0)
            # 5. Renderizar
            st.plotly_chart(fig_nueva, use_container_width=True)
        else:
            st.info("No hay suficientes datos para esta gráfica.")
```

### Agregar una nueva medida DAX en Power BI

```dax
-- Patrón estándar para nueva medida
Nueva Metrica =
CALCULATE(
    [Medida Base],              -- Referencia a medida existente
    FILTRO_1,                   -- Condiciones de filtro
    FILTRO_2
)
```

Antes de agregar una medida nueva, verificar:
1. ¿Ya existe una medida similar? Reutilizar con `CALCULATE()` en lugar de duplicar
2. ¿La medida necesita contexto de fila o de filtro? Usar `CALCULATE()` para filtros, `SUMX()/AVERAGEX()` para filas
3. ¿La medida tiene denominador? Siempre usar `DIVIDE()` para proteger contra división por cero

---

*Instructivo de Construcción — Case 05 ETL Pipeline · Israel Gómez Millán · igm4487@gmail.com*

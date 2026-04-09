"""
dashboard.py
============
Case 05 — Automated ETL Pipeline: Apple Product Signals Unification
Streamlit Dashboard

Author : Israel Gómez Millán
Contact: igm4487@gmail.com | linkedin.com/in/igm4487

Structure
---------
Tab 1 — Pipeline Monitor   : Extract → Transform → Load → Validate stages
Tab 2 — Unified Analysis   : Cross-product insights on the unified dataset

Usage
-----
    streamlit run dashboard.py

Requirements
------------
    pip install streamlit plotly pandas pyarrow
"""

import sqlite3
import warnings
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

warnings.filterwarnings("ignore")

# ─────────────────────────────────────────────
# PAGE CONFIG
# ─────────────────────────────────────────────
st.set_page_config(
    page_title="ETL Pipeline — Apple Signals",
    page_icon="🔄",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ─────────────────────────────────────────────
# CONSTANTS & APPLE PALETTE
# ─────────────────────────────────────────────
APPLE_BLUE   = "#0071e3"
APPLE_TEAL   = "#34aadc"
APPLE_SKY    = "#5ac8fa"
APPLE_GREEN  = "#30d158"
APPLE_ORANGE = "#ff9f0a"
APPLE_RED    = "#ff453a"
APPLE_DARK   = "#1d1d1f"
APPLE_GRAY   = "#6e6e73"
APPLE_LIGHT  = "#f5f5f7"

PALETTE = [APPLE_BLUE, APPLE_TEAL, APPLE_SKY, APPLE_GREEN, APPLE_ORANGE, APPLE_RED]

DB_PATH          = "data/apple_signals.db"
SQL_DIR          = Path("sql/")
REVENUE_CAP      = 500.0
DURATION_CAP     = 7200
QUALITY_THRESHOLD = 0.98

# ─────────────────────────────────────────────
# GLOBAL CSS
# ─────────────────────────────────────────────
st.markdown("""
<style>
    /* Main background */
    .stApp { background-color: #f5f5f7; }

    /* Sidebar */
    [data-testid="stSidebar"] {
        background-color: #1d1d1f;
    }
    [data-testid="stSidebar"] * { color: #f5f5f7 !important; }

    /* Metric cards */
    [data-testid="metric-container"] {
        background: white;
        border: 1px solid #d2d2d7;
        border-radius: 12px;
        padding: 16px 20px;
    }
    [data-testid="stMetricValue"] {
        font-size: 2rem !important;
        font-weight: 700;
        color: #0071e3 !important;
    }
    [data-testid="stMetricLabel"] {
        font-size: 0.8rem;
        color: #6e6e73;
        font-weight: 500;
    }

    /* Section headers */
    .section-header {
        font-size: 1.1rem;
        font-weight: 700;
        color: #1d1d1f;
        padding: 8px 0 4px 0;
        border-bottom: 2px solid #0071e3;
        margin-bottom: 12px;
    }

    /* Stage cards */
    .stage-card {
        background: white;
        border-radius: 12px;
        padding: 16px 20px;
        border-left: 4px solid #0071e3;
        margin-bottom: 12px;
    }
    .stage-card-warn {
        border-left: 4px solid #ff9f0a;
    }
    .stage-card-ok {
        border-left: 4px solid #30d158;
    }

    /* Quality badge */
    .badge-pass {
        background: #30d158;
        color: white;
        padding: 3px 10px;
        border-radius: 20px;
        font-size: 0.75rem;
        font-weight: 700;
    }
    .badge-fail {
        background: #ff453a;
        color: white;
        padding: 3px 10px;
        border-radius: 20px;
        font-size: 0.75rem;
        font-weight: 700;
    }

    /* Log box */
    .log-box {
        background: #1d1d1f;
        color: #30d158;
        font-family: monospace;
        font-size: 0.78rem;
        padding: 14px;
        border-radius: 8px;
        line-height: 1.6;
        max-height: 280px;
        overflow-y: auto;
    }

    /* Tab styling */
    .stTabs [data-baseweb="tab-list"] {
        gap: 8px;
        background: white;
        border-radius: 12px;
        padding: 6px;
        border: 1px solid #d2d2d7;
    }
    .stTabs [data-baseweb="tab"] {
        border-radius: 8px;
        font-weight: 600;
        color: #6e6e73;
    }
    .stTabs [aria-selected="true"] {
        background: #0071e3 !important;
        color: white !important;
    }

    /* Divider */
    hr { border-color: #d2d2d7; }
</style>
""", unsafe_allow_html=True)

# ─────────────────────────────────────────────
# DATA LOADING FUNCTIONS
# ─────────────────────────────────────────────
@st.cache_data
def load_source(table: str) -> pd.DataFrame:
    """Load a raw source table from SQLite."""
    conn = sqlite3.connect(DB_PATH)
    df = pd.read_sql(f"SELECT * FROM {table}", conn)
    conn.close()
    return df

@st.cache_data
def load_sql_query(filename: str) -> str:
    """Read SQL file contents."""
    return (SQL_DIR / filename).read_text(encoding="utf-8")

@st.cache_data
def run_extraction() -> dict:
    """Execute all three SQL extraction queries."""
    conn = sqlite3.connect(DB_PATH)
    results = {}
    sql_map = {
        "app_store" : "01_extract_app_store.sql",
        "streaming" : "02_extract_streaming.sql",
        "billing"   : "03_extract_billing.sql",
    }
    for key, fname in sql_map.items():
        query = (SQL_DIR / fname).read_text(encoding="utf-8")
        results[key] = pd.read_sql_query(query, conn)
    conn.close()
    return results

@st.cache_data
def run_transform(extracted: dict) -> pd.DataFrame:
    """Apply Python-side transformations and unify sources."""
    # App Store
    df_app = extracted["app_store"].copy()
    df_app["revenue_usd"] = df_app["revenue_usd"].clip(upper=REVENUE_CAP)
    df_app["event_date"]  = pd.to_datetime(df_app["event_date"], errors="coerce")
    df_app["is_monetized"] = (df_app["revenue_usd"] > 0).astype(int)

    app_sum = df_app.groupby("user_id").agg(
        app_total_revenue   = ("revenue_usd",   "sum"),
        app_total_events    = ("event_id",       "count"),
        app_purchase_count  = ("is_monetized",   "sum"),
        app_unique_apps     = ("app_id",         "nunique"),
        app_primary_device  = ("device_type",    lambda x: x.mode()[0]),
        app_primary_country = ("country_code",   lambda x: x.mode()[0] if x.notna().any() else np.nan),
        app_last_event_date = ("event_date",     "max"),
    ).reset_index()
    app_sum["app_conversion_rate"] = (
        app_sum["app_purchase_count"] / app_sum["app_total_events"]
    ).round(4)

    # Streaming
    df_str = extracted["streaming"].copy()
    df_str["duration_seconds"] = df_str["duration_seconds"].clip(upper=DURATION_CAP)
    df_str["session_start"]    = pd.to_datetime(df_str["session_start"], errors="coerce")

    str_sum = df_str.groupby("user_id").agg(
        stream_total_seconds   = ("duration_seconds", "sum"),
        stream_total_sessions  = ("session_id",        "count"),
        stream_completion_rate = ("completed",          "mean"),
        stream_avg_skip        = ("skip_count",         "mean"),
        stream_primary_content = ("content_type",       lambda x: x.mode()[0]),
        stream_avg_engagement  = ("engagement_score",   "mean"),
    ).reset_index()
    thr = str_sum["stream_total_seconds"].quantile(0.90)
    str_sum["stream_is_power_user"] = (str_sum["stream_total_seconds"] >= thr).astype(int)
    str_sum["stream_total_minutes"] = (str_sum["stream_total_seconds"] / 60).round(2)

    # Billing
    df_bil = extracted["billing"].copy()
    mode_pm = df_bil["payment_method"].mode()[0]
    df_bil["payment_method"] = df_bil["payment_method"].fillna(mode_pm)
    df_bil["billing_date"]   = pd.to_datetime(df_bil["billing_date"], errors="coerce")
    df_bil["churn_risk"]     = (df_bil["payment_risk_score"] >= 2).astype(int)

    bil_sum = df_bil.groupby("user_id").agg(
        billing_plan_type         = ("plan_type",             lambda x: x.mode()[0]),
        billing_total_paid        = ("billing_amount_usd",    "sum"),
        billing_lifetime_revenue  = ("user_lifetime_revenue", "max"),
        billing_months_subscribed = ("months_subscribed",     "max"),
        billing_churn_risk        = ("churn_risk",            "max"),
        billing_failed_count      = ("billing_status",        lambda x: (x == "failed").sum()),
        billing_payment_method    = ("payment_method",        lambda x: x.mode()[0]),
    ).reset_index()
    median_ltv = bil_sum["billing_lifetime_revenue"].median()
    bil_sum["billing_is_high_value"] = (
        bil_sum["billing_lifetime_revenue"] > median_ltv
    ).astype(int)

    # Unify
    unified = (
        app_sum
        .merge(str_sum, on="user_id", how="outer")
        .merge(bil_sum, on="user_id", how="outer")
    )
    unified["in_app_store"] = unified["app_total_events"].notna().astype(int)
    unified["in_streaming"] = unified["stream_total_sessions"].notna().astype(int)
    unified["in_billing"]   = unified["billing_total_records"].notna() if "billing_total_records" in unified.columns else unified["billing_total_paid"].notna()
    unified["in_billing"]   = unified["in_billing"].astype(int)
    unified["source_count"] = unified["in_app_store"] + unified["in_streaming"] + unified["in_billing"]
    unified["data_sources"] = (
        unified["in_app_store"].astype(str) + "_" +
        unified["in_streaming"].astype(str) + "_" +
        unified["in_billing"].astype(str)
    )
    unified["etl_processed_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    unified["etl_run_id"]       = datetime.now().strftime("%Y%m%d_%H%M%S")
    return unified

def compute_quality(unified: pd.DataFrame) -> dict:
    """Compute 5-dimension quality scores."""
    n     = len(unified)
    today = datetime.now().strftime("%Y-%m-%d")
    scores = {
        "Completeness": unified[["user_id","etl_run_id","source_count"]].notna().all(axis=1).sum() / n,
        "Uniqueness"  : unified["user_id"].nunique() / n,
        "Consistency" : unified["source_count"].between(1, 3).sum() / n,
        "Timeliness"  : unified["etl_processed_at"].str.startswith(today).sum() / n,
        "Validity"    : unified["data_sources"].str.match(r"^[01]_[01]_[01]$").sum() / n,
    }
    scores["Overall"] = float(np.mean(list(scores.values())))
    scores["passed"]  = scores["Overall"] >= QUALITY_THRESHOLD
    return scores

# ─────────────────────────────────────────────
# SIDEBAR
# ─────────────────────────────────────────────
with st.sidebar:
    st.markdown("## 🔄 ETL Pipeline")
    st.markdown("**Case 05 — Decision Intelligence**")
    st.markdown("---")

    st.markdown("**Data Sources**")
    st.markdown("- App Store Events")
    st.markdown("- Streaming Sessions")
    st.markdown("- Subscription Billing")
    st.markdown("---")

    st.markdown("**Pipeline Config**")
    st.markdown(f"- SEED: `42`")
    st.markdown(f"- Revenue cap: `${REVENUE_CAP:.0f}`")
    st.markdown(f"- Duration cap: `{DURATION_CAP}s`")
    st.markdown(f"- Quality threshold: `{QUALITY_THRESHOLD*100:.0f}%`")
    st.markdown("---")

    run_btn = st.button("▶  Run Pipeline", use_container_width=True, type="primary")
    st.markdown("---")
    st.markdown("**Author**")
    st.markdown("Israel Gómez Millán")
    st.markdown("[linkedin.com/in/igm4487](https://linkedin.com/in/igm4487)")

# ─────────────────────────────────────────────
# HEADER
# ─────────────────────────────────────────────
st.markdown(
    f'<div style="background:{APPLE_DARK};padding:24px 28px;border-radius:14px;margin-bottom:20px">'
    f'<h1 style="color:white;margin:0;font-size:1.6rem">🔄 Automated ETL Pipeline</h1>'
    f'<p style="color:{APPLE_GRAY};margin:4px 0 0 0;font-size:0.9rem">'
    f'Apple Product Signals Unification — Decision Intelligence Portfolio</p>'
    f'</div>',
    unsafe_allow_html=True
)

# ─────────────────────────────────────────────
# CHECK DB
# ─────────────────────────────────────────────
if not Path(DB_PATH).exists():
    st.error(
        "Database not found. Run `python generate_data.py --n 10000` first.",
        icon="🚨"
    )
    st.stop()

# ─────────────────────────────────────────────
# LOAD DATA
# ─────────────────────────────────────────────
with st.spinner("Loading pipeline data..."):
    raw   = {
        "app_store" : load_source("app_store_events"),
        "streaming" : load_source("streaming_sessions"),
        "billing"   : load_source("subscription_billing"),
    }
    extracted = run_extraction()
    unified   = run_transform(extracted)
    quality   = compute_quality(unified)

# ─────────────────────────────────────────────
# TOP KPIs
# ─────────────────────────────────────────────
total_raw = sum(len(v) for v in raw.values())
k1, k2, k3, k4, k5 = st.columns(5)
k1.metric("Total Raw Records",    f"{total_raw:,}")
k2.metric("Unified Users",        f"{len(unified):,}")
k3.metric("Features per User",    f"{len(unified.columns)}")
k4.metric("Full Coverage Users",  f"{(unified['source_count']==3).sum():,}")
k5.metric("Quality Score",
          f"{quality['Overall']*100:.1f}%",
          delta="✓ APPROVED" if quality["passed"] else "✗ FAILED")

st.markdown("---")

# ─────────────────────────────────────────────
# TABS
# ─────────────────────────────────────────────
tab1, tab2 = st.tabs(["🔄  Pipeline Monitor", "📊  Unified Analysis"])

# ══════════════════════════════════════════════
# TAB 1 — PIPELINE MONITOR
# ══════════════════════════════════════════════
with tab1:

    # ── STAGE 1: EXTRACT ──────────────────────
    st.markdown('<p class="section-header">Stage 1 — Extract (SQL Layer)</p>',
                unsafe_allow_html=True)

    e1, e2, e3 = st.columns(3)
    with e1:
        n_app = len(extracted["app_store"])
        n_raw_app = len(raw["app_store"])
        dupes = n_raw_app - n_app
        st.markdown(
            f'<div class="stage-card stage-card-ok">'
            f'<b>App Store Events</b><br>'
            f'<span style="font-size:1.5rem;color:{APPLE_BLUE};font-weight:700">{n_app:,}</span>'
            f' <span style="color:{APPLE_GRAY};font-size:0.8rem">rows extracted</span><br>'
            f'<span style="color:{APPLE_ORANGE};font-size:0.8rem">⚠ {dupes:,} duplicates removed</span><br>'
            f'<span style="color:{APPLE_GRAY};font-size:0.78rem">Techniques: 4 CTEs · ROW_NUMBER · CASE WHEN</span>'
            f'</div>',
            unsafe_allow_html=True)
    with e2:
        n_str = len(extracted["streaming"])
        skew  = extracted["streaming"]["clock_skew_corrected"].sum() if "clock_skew_corrected" in extracted["streaming"].columns else 0
        st.markdown(
            f'<div class="stage-card stage-card-ok">'
            f'<b>Streaming Sessions</b><br>'
            f'<span style="font-size:1.5rem;color:{APPLE_BLUE};font-weight:700">{n_str:,}</span>'
            f' <span style="color:{APPLE_GRAY};font-size:0.8rem">rows extracted</span><br>'
            f'<span style="color:{APPLE_ORANGE};font-size:0.8rem">⚠ {skew:,} clock-skew corrected</span><br>'
            f'<span style="color:{APPLE_GRAY};font-size:0.78rem">Techniques: JULIANDAY · LAG · RANK · SUM OVER</span>'
            f'</div>',
            unsafe_allow_html=True)
    with e3:
        n_bil = len(extracted["billing"])
        amt_c = extracted["billing"]["amount_corrected"].sum() if "amount_corrected" in extracted["billing"].columns else 0
        st.markdown(
            f'<div class="stage-card stage-card-ok">'
            f'<b>Subscription Billing</b><br>'
            f'<span style="font-size:1.5rem;color:{APPLE_BLUE};font-weight:700">{n_bil:,}</span>'
            f' <span style="color:{APPLE_GRAY};font-size:0.8rem">rows extracted</span><br>'
            f'<span style="color:{APPLE_ORANGE};font-size:0.8rem">⚠ {amt_c:,} negative amounts fixed</span><br>'
            f'<span style="color:{APPLE_GRAY};font-size:0.78rem">Techniques: Correlated subquery · DENSE_RANK</span>'
            f'</div>',
            unsafe_allow_html=True)

    # Extract charts
    ex1, ex2 = st.columns(2)
    with ex1:
        tier = extracted["app_store"]["revenue_tier"].value_counts().reset_index()
        tier.columns = ["tier", "count"]
        order = ["free","micro","standard","premium","enterprise","unknown"]
        tier["tier"] = pd.Categorical(tier["tier"], categories=order, ordered=True)
        tier = tier.sort_values("tier")
        fig = px.bar(tier, x="tier", y="count", color="tier",
                     color_discrete_sequence=PALETTE,
                     title="App Store — Revenue Tiers (SQL CASE WHEN)",
                     template="plotly_white")
        fig.update_layout(showlegend=False, height=300,
                          plot_bgcolor="white", paper_bgcolor="white",
                          title_font_color=APPLE_DARK)
        fig.update_traces(marker_line_width=0)
        st.plotly_chart(fig, use_container_width=True)

    with ex2:
        risk = extracted["billing"]["payment_risk_label"].value_counts().reset_index()
        risk.columns = ["label", "count"]
        color_map = {"low":APPLE_GREEN,"medium":APPLE_ORANGE,
                     "high":APPLE_RED,"critical":"#8e0000"}
        fig2 = px.pie(risk, names="label", values="count",
                      color="label", color_discrete_map=color_map,
                      title="Billing — Payment Risk Distribution (SQL scoring)",
                      hole=0.45, template="plotly_white")
        fig2.update_layout(height=300, paper_bgcolor="white",
                           title_font_color=APPLE_DARK)
        fig2.update_traces(textinfo="percent+label")
        st.plotly_chart(fig2, use_container_width=True)

    st.markdown("---")

    # ── STAGE 2: TRANSFORM ────────────────────
    st.markdown('<p class="section-header">Stage 2 — Transform (Python Layer)</p>',
                unsafe_allow_html=True)

    t1, t2, t3, t4 = st.columns(4)
    rev_out = int((raw["app_store"]["revenue_usd"].fillna(0) > REVENUE_CAP).sum())
    dur_out = int((raw["streaming"]["duration_seconds"].fillna(0) > DURATION_CAP).sum())
    null_pm = int(raw["billing"]["payment_method"].isna().sum())
    n_power = int(unified["stream_is_power_user"].sum()) if "stream_is_power_user" in unified.columns else 0

    t1.metric("Revenue Outliers Capped",  f"{rev_out:,}", delta=f">${REVENUE_CAP:.0f} USD")
    t2.metric("Duration Outliers Capped", f"{dur_out:,}", delta=f">{DURATION_CAP}s")
    t3.metric("Nulls Imputed (payment)",  f"{null_pm:,}", delta="mode fill")
    t4.metric("Power Users Identified",   f"{n_power:,}", delta="top 10%")

    tr1, tr2 = st.columns(2)
    with tr1:
        sc = unified["source_count"].value_counts().sort_index().reset_index()
        sc.columns = ["sources", "users"]
        sc["label"] = sc["sources"].map({1:"1 source",2:"2 sources",3:"3 sources"})
        fig3 = px.bar(sc, x="label", y="users", color="label",
                      color_discrete_sequence=[APPLE_SKY, APPLE_TEAL, APPLE_BLUE],
                      title="Unified Dataset — Source Coverage per User",
                      template="plotly_white")
        fig3.update_layout(showlegend=False, height=300,
                           plot_bgcolor="white", paper_bgcolor="white",
                           title_font_color=APPLE_DARK)
        fig3.update_traces(marker_line_width=0)
        st.plotly_chart(fig3, use_container_width=True)

    with tr2:
        rev = unified["app_total_revenue"].dropna()
        rev = rev[rev > 0]
        fig4 = px.histogram(rev, nbins=40, color_discrete_sequence=[APPLE_BLUE],
                            title="App Revenue Distribution per User (post-capping)",
                            template="plotly_white")
        fig4.update_layout(height=300, plot_bgcolor="white", paper_bgcolor="white",
                           title_font_color=APPLE_DARK, showlegend=False)
        fig4.update_traces(marker_line_width=0)
        st.plotly_chart(fig4, use_container_width=True)

    st.markdown("---")

    # ── STAGE 3: LOAD ─────────────────────────
    st.markdown('<p class="section-header">Stage 3 — Load (Output Layer)</p>',
                unsafe_allow_html=True)

    lo1, lo2, lo3 = st.columns(3)
    with lo1:
        pq_path = list(Path("output").glob("*.parquet"))
        pq_size = sum(p.stat().st_size for p in pq_path) / 1024 if pq_path else 0
        st.markdown(
            f'<div class="stage-card stage-card-ok">'
            f'<b>Parquet (Primary)</b><br>'
            f'<span style="font-size:1.3rem;color:{APPLE_GREEN};font-weight:700">{pq_size:.1f} KB</span><br>'
            f'<span style="color:{APPLE_GRAY};font-size:0.8rem">Columnar · Schema-preserving<br>'
            f'Engine: pyarrow · {len(pq_path)} file(s)</span>'
            f'</div>',
            unsafe_allow_html=True)
    with lo2:
        csv_path = list(Path("output").glob("*.csv"))
        csv_size = sum(p.stat().st_size for p in csv_path) / 1024 if csv_path else 0
        st.markdown(
            f'<div class="stage-card stage-card-ok">'
            f'<b>CSV (Secondary)</b><br>'
            f'<span style="font-size:1.3rem;color:{APPLE_GREEN};font-weight:700">{csv_size:.1f} KB</span><br>'
            f'<span style="color:{APPLE_GRAY};font-size:0.8rem">Human-readable · BI compatible<br>'
            f'UTF-8 · {len(csv_path)} file(s)</span>'
            f'</div>',
            unsafe_allow_html=True)
    with lo3:
        log_path = list(Path("logs").glob("*.log"))
        st.markdown(
            f'<div class="stage-card stage-card-ok">'
            f'<b>Audit Logs</b><br>'
            f'<span style="font-size:1.3rem;color:{APPLE_GREEN};font-weight:700">{len(log_path)} files</span><br>'
            f'<span style="color:{APPLE_GRAY};font-size:0.8rem">Timestamped per run<br>'
            f'INFO · WARNING · ERROR levels</span>'
            f'</div>',
            unsafe_allow_html=True)

    # Log viewer
    latest_log = Path("logs/etl_latest.log")
    if latest_log.exists():
        with st.expander("📋 Latest Pipeline Log", expanded=False):
            log_lines = latest_log.read_text(encoding="utf-8").strip().split("\n")
            colored = []
            for line in log_lines[-40:]:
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
                unsafe_allow_html=True)

    st.markdown("---")

    # ── STAGE 4: VALIDATE ─────────────────────
    st.markdown('<p class="section-header">Stage 4 — Validate (Quality Gate)</p>',
                unsafe_allow_html=True)

    dims = ["Completeness","Uniqueness","Consistency","Timeliness","Validity"]
    scores_vals = [quality[d] * 100 for d in dims]

    qc1, qc2 = st.columns([1.3, 1])
    with qc1:
        fig_q = go.Figure()
        colors_q = [APPLE_GREEN if v >= 98 else APPLE_RED for v in scores_vals]
        fig_q.add_trace(go.Bar(
            x=scores_vals, y=dims, orientation="h",
            marker_color=colors_q, marker_line_width=0,
            text=[f"{v:.2f}%" for v in scores_vals],
            textposition="outside",
        ))
        fig_q.add_vline(x=98, line_dash="dash", line_color=APPLE_GRAY,
                        annotation_text="98% threshold",
                        annotation_position="top right")
        fig_q.update_layout(
            title="Quality Dimensions", height=300,
            xaxis=dict(range=[90, 102], title="Score (%)"),
            plot_bgcolor="white", paper_bgcolor="white",
            title_font_color=APPLE_DARK, showlegend=False,
        )
        st.plotly_chart(fig_q, use_container_width=True)

    with qc2:
        overall = quality["Overall"] * 100
        status_color = APPLE_GREEN if quality["passed"] else APPLE_RED
        status_text  = "✓ PIPELINE APPROVED" if quality["passed"] else "✗ PIPELINE FAILED"

        fig_gauge = go.Figure(go.Indicator(
            mode="gauge+number",
            value=overall,
            number={"suffix": "%", "font": {"size": 36, "color": APPLE_BLUE}},
            gauge={
                "axis": {"range": [85, 100], "tickcolor": APPLE_GRAY},
                "bar":  {"color": APPLE_BLUE},
                "steps": [
                    {"range": [85, 98],  "color": "#ffeee8"},
                    {"range": [98, 100], "color": "#eaf9ee"},
                ],
                "threshold": {
                    "line": {"color": APPLE_GREEN, "width": 3},
                    "thickness": 0.8, "value": 98
                },
            },
            title={"text": status_text,
                   "font": {"color": status_color, "size": 13}},
        ))
        fig_gauge.update_layout(height=300, paper_bgcolor="white")
        st.plotly_chart(fig_gauge, use_container_width=True)

    # Dimension detail table
    dim_df = pd.DataFrame({
        "Dimension"  : dims,
        "Score"      : [f"{quality[d]*100:.2f}%" for d in dims],
        "Threshold"  : ["98%","100%","99%","95%","99%"],
        "Status"     : ["✓ PASS" if quality[d] >= QUALITY_THRESHOLD else "✗ FAIL" for d in dims],
    })
    st.dataframe(dim_df, use_container_width=True, hide_index=True,
                 column_config={
                     "Status": st.column_config.TextColumn(width="small"),
                     "Score":  st.column_config.TextColumn(width="small"),
                 })

# ══════════════════════════════════════════════
# TAB 2 — UNIFIED ANALYSIS
# ══════════════════════════════════════════════
with tab2:

    st.markdown('<p class="section-header">Unified Dataset — Cross-Product Insights</p>',
                unsafe_allow_html=True)

    # Filters
    fc1, fc2, fc3 = st.columns(3)
    with fc1:
        source_filter = st.selectbox(
            "Source Coverage",
            ["All Users", "All 3 Sources", "App Store only", "Streaming only", "Billing only"])
    with fc2:
        plan_opts = ["All Plans"] + sorted(unified["billing_plan_type"].dropna().unique().tolist())
        plan_filter = st.selectbox("Subscription Plan", plan_opts)
    with fc3:
        device_opts = ["All Devices"] + sorted(unified["app_primary_device"].dropna().unique().tolist())
        device_filter = st.selectbox("Primary Device", device_opts)

    # Apply filters
    df = unified.copy()
    if source_filter == "All 3 Sources":
        df = df[df["source_count"] == 3]
    elif source_filter == "App Store only":
        df = df[df["in_app_store"] == 1]
    elif source_filter == "Streaming only":
        df = df[df["in_streaming"] == 1]
    elif source_filter == "Billing only":
        df = df[df["in_billing"] == 1]
    if plan_filter != "All Plans":
        df = df[df["billing_plan_type"] == plan_filter]
    if device_filter != "All Devices":
        df = df[df["app_primary_device"] == device_filter]

    st.caption(f"Showing **{len(df):,}** users after filters")
    st.markdown("---")

    # ── KPIs ──────────────────────────────────
    ua1, ua2, ua3, ua4, ua5 = st.columns(5)
    ua1.metric("Avg App Revenue",
               f"${df['app_total_revenue'].mean():.2f}" if df['app_total_revenue'].notna().any() else "N/A")
    ua2.metric("Avg Streaming",
               f"{df['stream_total_minutes'].mean():.1f} min" if df['stream_total_minutes'].notna().any() else "N/A")
    ua3.metric("Avg LTV",
               f"${df['billing_lifetime_revenue'].mean():.2f}" if df['billing_lifetime_revenue'].notna().any() else "N/A")
    ua4.metric("Churn Risk Rate",
               f"{df['billing_churn_risk'].mean()*100:.1f}%" if df['billing_churn_risk'].notna().any() else "N/A")
    ua5.metric("Power Users",
               f"{df['stream_is_power_user'].sum():,}" if df['stream_is_power_user'].notna().any() else "N/A")

    st.markdown("---")

    # ── ROW 1: Revenue & Streaming ─────────────
    r1c1, r1c2 = st.columns(2)
    with r1c1:
        full = df[df["source_count"] == 3].dropna(subset=["stream_total_minutes","app_total_revenue"])
        if len(full) > 10:
            full["user_type"] = full["stream_is_power_user"].map({1:"Power User", 0:"Regular User"})
            fig5 = px.scatter(
                full, x="stream_total_minutes", y="app_total_revenue",
                color="user_type",
                color_discrete_map={"Power User": APPLE_ORANGE, "Regular User": APPLE_BLUE},
                opacity=0.55, size_max=8,
                title="Revenue vs Streaming Engagement",
                labels={"stream_total_minutes":"Streaming (min)",
                        "app_total_revenue":"App Revenue (USD)"},
                template="plotly_white",
            )
            fig5.update_layout(height=340, plot_bgcolor="white", paper_bgcolor="white",
                               title_font_color=APPLE_DARK, legend_title_text="")
            st.plotly_chart(fig5, use_container_width=True)
        else:
            st.info("Not enough users with full coverage for this chart. Try 'All Users' filter.")

    with r1c2:
        plan_ltv = df.groupby("billing_plan_type")["billing_lifetime_revenue"].mean().dropna().sort_values(ascending=False).reset_index()
        if len(plan_ltv):
            fig6 = px.bar(plan_ltv, x="billing_plan_type", y="billing_lifetime_revenue",
                          color="billing_plan_type", color_discrete_sequence=PALETTE,
                          title="Avg Lifetime Revenue by Plan Type",
                          labels={"billing_plan_type":"Plan", "billing_lifetime_revenue":"Avg LTV (USD)"},
                          template="plotly_white")
            fig6.update_layout(showlegend=False, height=340,
                               plot_bgcolor="white", paper_bgcolor="white",
                               title_font_color=APPLE_DARK)
            fig6.update_traces(marker_line_width=0)
            st.plotly_chart(fig6, use_container_width=True)

    # ── ROW 2: Churn & Conversion ──────────────
    r2c1, r2c2 = st.columns(2)
    with r2c1:
        churn_content = df.groupby("stream_primary_content")["billing_churn_risk"].mean().dropna().sort_values(ascending=False).reset_index()
        if len(churn_content):
            churn_content["churn_pct"] = churn_content["billing_churn_risk"] * 100
            colors_churn = [APPLE_RED if v > 20 else APPLE_GREEN for v in churn_content["churn_pct"]]
            fig7 = px.bar(churn_content, x="stream_primary_content", y="churn_pct",
                          title="Churn Risk Rate by Content Preference",
                          labels={"stream_primary_content":"Content Type","churn_pct":"Churn Risk (%)"},
                          template="plotly_white")
            fig7.update_traces(marker_color=colors_churn, marker_line_width=0)
            fig7.add_hline(y=20, line_dash="dash", line_color=APPLE_GRAY,
                           annotation_text="20% baseline")
            fig7.update_layout(showlegend=False, height=340,
                               plot_bgcolor="white", paper_bgcolor="white",
                               title_font_color=APPLE_DARK)
            st.plotly_chart(fig7, use_container_width=True)

    with r2c2:
        device_conv = df.groupby("app_primary_device")["app_conversion_rate"].mean().dropna().sort_values(ascending=False).reset_index()
        if len(device_conv):
            fig8 = px.bar(device_conv, x="app_primary_device", y="app_conversion_rate",
                          color="app_primary_device", color_discrete_sequence=PALETTE,
                          title="Avg App Conversion Rate by Device",
                          labels={"app_primary_device":"Device","app_conversion_rate":"Conversion Rate"},
                          template="plotly_white")
            fig8.update_layout(showlegend=False, height=340,
                               plot_bgcolor="white", paper_bgcolor="white",
                               title_font_color=APPLE_DARK)
            fig8.update_traces(marker_line_width=0)
            st.plotly_chart(fig8, use_container_width=True)

    # ── ROW 3: High-value segment ──────────────
    st.markdown("---")
    st.markdown('<p class="section-header">High-Value vs Standard User Comparison</p>',
                unsafe_allow_html=True)

    hv = df[df.get("billing_is_high_value", pd.Series(dtype=int)) == 1] if "billing_is_high_value" in df.columns else pd.DataFrame()
    lv = df[df.get("billing_is_high_value", pd.Series(dtype=int)) == 0] if "billing_is_high_value" in df.columns else pd.DataFrame()

    if len(hv) > 5 and len(lv) > 5:
        metrics_compare = {
            "Avg App Revenue (USD)"     : ("app_total_revenue",       "mean"),
            "Avg Streaming (min)"       : ("stream_total_minutes",     "mean"),
            "Completion Rate"           : ("stream_completion_rate",   "mean"),
            "Avg Months Subscribed"     : ("billing_months_subscribed","mean"),
            "Power User Rate"           : ("stream_is_power_user",     "mean"),
            "Churn Risk Rate"           : ("billing_churn_risk",       "mean"),
            "Unique Apps Used"          : ("app_unique_apps",          "mean"),
        }
        compare_rows = []
        for label, (col, agg) in metrics_compare.items():
            if col in df.columns:
                hv_val = hv[col].mean()
                lv_val = lv[col].mean()
                delta  = ((hv_val - lv_val) / lv_val * 100) if lv_val and lv_val != 0 else 0
                compare_rows.append({
                    "Metric"       : label,
                    "High-Value"   : round(hv_val, 3),
                    "Standard"     : round(lv_val, 3),
                    "Delta %"      : f"{delta:+.1f}%",
                })
        compare_df = pd.DataFrame(compare_rows)

        cmp_chart, cmp_tbl = st.columns([1.4, 1])
        with cmp_chart:
            fig9 = px.bar(
                compare_df.melt(id_vars="Metric", value_vars=["High-Value","Standard"],
                                var_name="Segment", value_name="Value"),
                x="Value", y="Metric", color="Segment", barmode="group",
                color_discrete_map={"High-Value": APPLE_BLUE, "Standard": APPLE_GRAY},
                title="High-Value vs Standard Users",
                template="plotly_white", orientation="h",
            )
            fig9.update_layout(height=380, plot_bgcolor="white", paper_bgcolor="white",
                               title_font_color=APPLE_DARK, legend_title_text="")
            fig9.update_traces(marker_line_width=0)
            st.plotly_chart(fig9, use_container_width=True)

        with cmp_tbl:
            st.markdown(f"**High-Value users:** {len(hv):,}")
            st.markdown(f"**Standard users:** {len(lv):,}")
            st.dataframe(compare_df, use_container_width=True, hide_index=True)
    else:
        st.info("Select 'All Users' or 'All 3 Sources' to see the segment comparison.")

    # ── Data preview ──────────────────────────
    st.markdown("---")
    with st.expander("🔍 Unified Dataset Preview", expanded=False):
        preview_cols = [
            "user_id", "source_count", "data_sources",
            "app_total_revenue", "app_conversion_rate",
            "stream_total_minutes", "stream_completion_rate", "stream_is_power_user",
            "billing_plan_type", "billing_lifetime_revenue", "billing_churn_risk",
            "billing_is_high_value",
        ]
        preview_cols = [c for c in preview_cols if c in df.columns]
        st.dataframe(
            df[preview_cols].head(50).round(3),
            use_container_width=True, hide_index=True,
        )
        st.caption(f"Showing first 50 of {len(df):,} rows · {len(df.columns)} total columns")

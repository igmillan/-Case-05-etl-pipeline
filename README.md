# Case 05 — Automated ETL Pipeline: Apple Product Signals Unification

**Author:** Israel Gómez Millán · igm4487@gmail.com · [linkedin.com/in/igm4487](https://linkedin.com/in/igm4487)  
**Stack:** Python · SQL (SQLite) · pandas · pyarrow  
**Seed:** 42 · **N:** 10,000 (notebook) / 500,000 (standalone script)

---

## Business Problem

Apple's Decision Intelligence team manages behavioral data from three independent
product domains — App Store, Apple Music/Podcasts, and subscription billing — each
maintained by separate engineering teams with incompatible schemas, inconsistent
quality standards, and no shared user identifier strategy.

The result: analysts spend approximately **40% of their time manually reconciling
sources** before any analysis can begin. Executive dashboards reflect stale,
single-source views of user behavior. Churn models lack the cross-product signals
needed to identify at-risk subscribers before their billing cycle fails.

---

## Solution

A production-grade ETL pipeline that automates the full workflow:

```
Extract (SQL) → Transform (Python) → Load (Parquet/CSV) → Validate (Quality Gate)
```

The pipeline delivers a **certified, audit-ready unified dataset** — one row per
user, 36 features from three sources — in under 2 seconds, with automatic anomaly
detection, data lineage tracking, and a structured quality report.

---

## Repository Structure

```
case-05-etl-pipeline/
├── case_05_etl_pipeline.ipynb   ← Main notebook (start here)
├── etl_pipeline.py              ← ETLPipeline orchestrator class
├── generate_data.py             ← Synthetic data generator (3 sources)
├── sql/
│   ├── 01_extract_app_store.sql ← CTE + ROW_NUMBER deduplication
│   ├── 02_extract_streaming.sql ← Window functions + clock-skew fix
│   └── 03_extract_billing.sql   ← Correlated subquery + risk scoring
├── output/                      ← Generated at runtime (gitignored)
├── logs/                        ← Generated at runtime (gitignored)
├── data/                        ← Generated at runtime (gitignored)
├── business_case/
│   └── BUSINESS_CASE.pdf        ← Executive justification document
├── README.md
├── requirements.txt
├── .gitignore
└── MANUAL_TECNICO.md            ← Step-by-step command reference
```

> **Note:** `data/`, `output/`, and `logs/` are never committed to the repository.
> All datasets are generated automatically by `generate_data.py`.

---

## Pipeline Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    DATA SOURCES (SQLite)                    │
│  app_store_events │ streaming_sessions │ subscription_billing│
└──────────┬────────────────┬───────────────────┬─────────────┘
           │                │                   │
           ▼                ▼                   ▼
┌─────────────────────────────────────────────────────────────┐
│              STAGE 1: EXTRACT (SQL Layer)                   │
│  CTEs · ROW_NUMBER · CASE WHEN · LAG · RANK · Subqueries   │
└──────────────────────────┬──────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────┐
│            STAGE 2: TRANSFORM (Python Layer)                │
│  Outlier capping · Null imputation · Feature engineering    │
│  User-level aggregation · Multi-source unification          │
└──────────────────────────┬──────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────┐
│               STAGE 3: LOAD (Output Layer)                  │
│          Parquet (primary) · CSV (secondary)                │
└──────────────────────────┬──────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────┐
│            STAGE 4: VALIDATE (Quality Gate)                 │
│  Completeness · Uniqueness · Consistency · Timeliness       │
│  Validity · Quality Report · Pipeline Approval Gate         │
└─────────────────────────────────────────────────────────────┘
```

---

## Data Sources

| Source | Table | Rows (N=10K) | Granularity | Key Anomalies |
|---|---|---|---|---|
| App Store | `app_store_events` | ~5,000 | Per transaction | ~0.5% duplicate event_ids |
| Streaming | `streaming_sessions` | ~3,500 | Per session | ~1% clock-skew errors |
| Billing | `subscription_billing` | ~1,500 | Per billing cycle | ~1% negative amounts |

---

## SQL Techniques Demonstrated

| Query | Technique | Business Purpose |
|---|---|---|
| `01_extract_app_store.sql` | 4 chained CTEs | Modular query decomposition |
| `01_extract_app_store.sql` | `ROW_NUMBER() OVER (PARTITION BY event_id)` | Deduplication of retry errors |
| `01_extract_app_store.sql` | Multi-level `CASE WHEN` | Revenue tier classification |
| `02_extract_streaming.sql` | `JULIANDAY()` arithmetic | Clock-skew anomaly detection |
| `02_extract_streaming.sql` | `LAG()` window function | Session-over-session comparison |
| `02_extract_streaming.sql` | `RANK() OVER (PARTITION BY user_id)` | User engagement ranking |
| `02_extract_streaming.sql` | `SUM() OVER()` running total | Cumulative listening time |
| `03_extract_billing.sql` | Correlated subquery | Per-user LTV calculation |
| `03_extract_billing.sql` | `ABS()` + audit flag | Negative amount correction |
| `03_extract_billing.sql` | `DENSE_RANK()` | Payment reliability ranking |

---

## Key Results

| KPI | Result |
|---|---|
| Pipeline execution time | < 2 seconds |
| Data quality score | 100% (threshold: 98%) |
| Users unified | 1,000 unique user profiles |
| Features in unified dataset | 36 columns |
| Users with full cross-product coverage | ~44% |
| Anomaly types auto-detected | 3 (duplicates, clock-skew, negatives) |
| Output formats | Parquet + CSV |
| Audit trail | Per-run timestamped logs |

---

## Business Recommendations

**1. Cross-Product Retention Programs**  
Users present in all three sources (App Store + Streaming + Billing) generate
significantly higher lifetime revenue. Single-source users should be targeted
with cross-product onboarding campaigns.

**2. Payment Risk Early Warning**  
The `billing_churn_risk` flag identifies at-risk subscribers before their
billing cycle fails. Content preference correlates with churn — podcast-primary
users show distinct risk patterns vs music-primary users.

**3. Device-Plan Conversion Optimization**  
Conversion rates vary significantly by device × plan combination.
Personalizing App Store promotional surfaces based on device type and
current subscription plan drives measurable uplift with zero additional
data collection cost.

---

## Quick Start

### 1. Clone and install dependencies

```bash
git clone https://github.com/igm4487/case-05-etl-pipeline.git
cd case-05-etl-pipeline
pip install -r requirements.txt
```

### 2. Generate data

```bash
# Notebook-compatible (10K records)
python generate_data.py --n 10000

# Full scale (500K records) — recommended for local execution
python generate_data.py
```

### 3. Run the notebook

```bash
jupyter notebook case_05_etl_pipeline.ipynb
```

### 4. Or run the pipeline directly

```python
from etl_pipeline import ETLPipeline

pipeline = ETLPipeline(
    db_path = "data/apple_signals.db",
    sql_dir = "sql/",
    out_dir = "output/",
    log_dir = "logs/",
)
results = pipeline.run()
print(results["quality_report"]["report_text"])
```

---

## Governance

| Standard | Convention |
|---|---|
| Reproducibility | `SEED = 42` across all scripts |
| Naming | `snake_case` · domain prefixes · semantic suffixes |
| Logging | `INFO / WARNING / ERROR` · timestamp · stage · detail |
| Quality | 5 dimensions · 98% threshold · auto-generated report |
| Commits | Conventional Commits (`feat:`, `fix:`, `docs:`, `data:`) |
| Docstrings | NumPy style — parameters, returns, raises, notes |
| Data | Never committed — auto-generated at runtime |

---

## Part of the Apple Decision Intelligence Portfolio

| Case | Topic | Stack |
|---|---|---|
| [Case 01](../case-01-user-retention) | User Retention & Churn Prediction | XGBoost · SHAP |
| [Case 02](../case-02-appstore-conversion) | App Store Conversion Optimization | Funnel Analysis · A/B Testing |
| [Case 03](../case-03-fraud-detection) | Financial Fraud Detection | XGBoost · SHAP · Imbalanced Learning |
| [Case 04](../case-04-health-underwriting) | Health Insurance Underwriting | Multi-class Classification · SHAP |
| **Case 05** | **Automated ETL Pipeline** | **SQL · Python · pandas · pyarrow** |

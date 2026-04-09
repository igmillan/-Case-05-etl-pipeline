"""
etl_pipeline.py
===============
Case 05 — Automated ETL Pipeline: Apple Product Signals Unification
Author : Israel Gómez Millán
Contact: igm4487@gmail.com | linkedin.com/in/igm4487

Purpose
-------
Orchestrates the full Extract → Transform → Load → Validate workflow
for unifying three Apple product signal sources into a single
analysis-ready dataset.

Architecture
------------
  ETLPipeline (class)
  ├── extract()        : Loads SQL queries and executes against SQLite
  ├── transform()      : Python-side cleaning, feature engineering, unification
  ├── load()           : Saves unified dataset to Parquet and CSV
  ├── validate()       : Measures 5 data quality dimensions
  └── run()            : Orchestrates the full pipeline end-to-end

Usage
-----
  from etl_pipeline import ETLPipeline

  pipeline = ETLPipeline(
      db_path  = "data/apple_signals.db",
      sql_dir  = "sql/",
      out_dir  = "output/",
      log_dir  = "logs/",
  )
  results = pipeline.run()

Governance
----------
  SEED        = 42
  Log format  = timestamp | level | stage | message
  Quality     = 5 dimensions — threshold ≥ 98% for pipeline approval
"""

import logging
import os
import sqlite3
import sys
from datetime import datetime
from pathlib import Path
from typing import Dict, Optional, Tuple

import numpy as np
import pandas as pd

# ─────────────────────────────────────────────
# CONSTANTS
# ─────────────────────────────────────────────
SEED               = 42
LOG_FORMAT         = "%(asctime)s | %(levelname)-8s | %(stage)-10s | %(message)s"
DATE_FORMAT        = "%Y-%m-%d %H:%M:%S"
QUALITY_THRESHOLD  = 0.98       # 98% minimum for pipeline approval
REVENUE_OUTLIER_CAP = 500.0     # USD cap for anomaly correction
DURATION_OUTLIER_CAP = 7200     # 2 hours cap in seconds


# ─────────────────────────────────────────────
# CUSTOM LOGGER ADAPTER
# ─────────────────────────────────────────────
class StageLogger(logging.LoggerAdapter):
    """
    LoggerAdapter that injects a 'stage' field into every log record.
    Allows consistent stage-aware formatting without repeating the
    stage name in every logger.info() call.

    Parameters
    ----------
    logger : logging.Logger
        Base logger to wrap.
    stage : str
        Current pipeline stage name (extract, transform, load, validate).

    Example
    -------
    >>> log = StageLogger(base_logger, "extract")
    >>> log.info("Loading app_store_events")
    # → 2026-04-06 10:00:00 | INFO     | extract    | Loading app_store_events
    """
    def process(self, msg, kwargs):
        return msg, {**kwargs, "extra": {"stage": self.extra.get("stage", "pipeline")}}


# ─────────────────────────────────────────────
# ETL PIPELINE CLASS
# ─────────────────────────────────────────────
class ETLPipeline:
    """
    End-to-end ETL pipeline for Apple product signal unification.

    Orchestrates Extract → Transform → Load → Validate across three
    source schemas: App Store Events, Streaming Sessions, and
    Subscription Billing.

    Parameters
    ----------
    db_path : str
        Path to the SQLite database containing the three source tables.
    sql_dir : str
        Directory containing the three .sql extraction query files.
    out_dir : str
        Directory where output files (Parquet, CSV) will be saved.
    log_dir : str
        Directory where log files will be written.
    n_sample : int, optional
        If provided, limits the extracted rows per source for fast
        iteration. Set to None to process all records (default: None).

    Attributes
    ----------
    run_id : str
        Timestamp-based unique identifier for this pipeline execution.
        Format: YYYYMMDD_HHMMSS. Used in output and log filenames.
    results : dict
        Populated after run() completes. Contains extracted DataFrames,
        unified DataFrame, quality report, and timing metrics.

    Example
    -------
    >>> pipeline = ETLPipeline(
    ...     db_path="data/apple_signals.db",
    ...     sql_dir="sql/",
    ...     out_dir="output/",
    ...     log_dir="logs/",
    ... )
    >>> results = pipeline.run()
    >>> print(results["quality_report"])
    """

    def __init__(
        self,
        db_path : str = "data/apple_signals.db",
        sql_dir : str = "sql/",
        out_dir : str = "output/",
        log_dir : str = "logs/",
        n_sample: Optional[int] = None,
    ) -> None:
        self.db_path   = db_path
        self.sql_dir   = Path(sql_dir)
        self.out_dir   = Path(out_dir)
        self.log_dir   = Path(log_dir)
        self.n_sample  = n_sample
        self.run_id    = datetime.now().strftime("%Y%m%d_%H%M%S")
        self.results   = {}

        # Create directories
        self.out_dir.mkdir(parents=True, exist_ok=True)
        self.log_dir.mkdir(parents=True, exist_ok=True)

        # Setup logging
        self._logger = self._setup_logger()

    # ──────────────────────────────────────────
    # PRIVATE: LOGGER SETUP
    # ──────────────────────────────────────────
    def _setup_logger(self) -> logging.Logger:
        """
        Configures a logger that writes simultaneously to:
        - Console (stdout) for interactive use
        - Timestamped log file for audit trail
        - etl_latest.log (always overwritten) for quick debugging

        Returns
        -------
        logging.Logger
            Configured logger with two file handlers and one stream handler.
        """
        logger = logging.getLogger(f"etl_pipeline_{self.run_id}")
        logger.setLevel(logging.DEBUG)

        formatter = logging.Formatter(LOG_FORMAT, datefmt=DATE_FORMAT)

        # Console handler
        console_h = logging.StreamHandler(sys.stdout)
        console_h.setLevel(logging.INFO)
        console_h.setFormatter(formatter)

        # Timestamped file handler
        ts_log_path = self.log_dir / f"etl_run_{self.run_id}.log"
        file_h = logging.FileHandler(ts_log_path, encoding="utf-8")
        file_h.setLevel(logging.DEBUG)
        file_h.setFormatter(formatter)

        # Latest log (overwritten each run)
        latest_h = logging.FileHandler(
            self.log_dir / "etl_latest.log", mode="w", encoding="utf-8"
        )
        latest_h.setLevel(logging.DEBUG)
        latest_h.setFormatter(formatter)

        logger.addHandler(console_h)
        logger.addHandler(file_h)
        logger.addHandler(latest_h)

        return logger

    def _log(self, level: str, stage: str, message: str) -> None:
        """
        Unified logging helper that injects stage context into every record.

        Parameters
        ----------
        level : str
            Log level: 'info', 'warning', or 'error'.
        stage : str
            Pipeline stage name for context (e.g., 'extract', 'transform').
        message : str
            Log message text.
        """
        extra = {"stage": stage}
        getattr(self._logger, level)(message, extra=extra)

    # ──────────────────────────────────────────
    # PRIVATE: SQL LOADER
    # ──────────────────────────────────────────
    def _load_sql(self, filename: str) -> str:
        """
        Reads a .sql file from sql_dir and returns its content as a string.

        Parameters
        ----------
        filename : str
            SQL filename (e.g., '01_extract_app_store.sql').

        Returns
        -------
        str
            Full SQL query text.

        Raises
        ------
        FileNotFoundError
            If the SQL file does not exist at sql_dir/filename.
        """
        path = self.sql_dir / filename
        if not path.exists():
            raise FileNotFoundError(f"SQL file not found: {path}")
        with open(path, "r", encoding="utf-8") as f:
            return f.read()

    # ──────────────────────────────────────────
    # PRIVATE: SQL EXECUTOR
    # ──────────────────────────────────────────
    def _execute_sql(self, query: str, stage: str) -> pd.DataFrame:
        """
        Executes a SQL query against the SQLite database and returns
        results as a DataFrame.

        Parameters
        ----------
        query : str
            Full SQL query string to execute.
        stage : str
            Pipeline stage name for logging context.

        Returns
        -------
        pd.DataFrame
            Query results. Empty DataFrame if no rows returned.

        Raises
        ------
        sqlite3.OperationalError
            If the SQL syntax is invalid or tables are not found.
        FileNotFoundError
            If db_path does not exist.
        """
        if not os.path.exists(self.db_path):
            raise FileNotFoundError(f"Database not found: {self.db_path}")

        conn = sqlite3.connect(self.db_path)
        try:
            df = pd.read_sql_query(query, conn)
            if self.n_sample and len(df) > self.n_sample:
                df = df.sample(n=self.n_sample, random_state=SEED)
                self._log("info", stage, f"  Sampled to {self.n_sample:,} rows")
        finally:
            conn.close()
        return df

    # ──────────────────────────────────────────
    # STAGE 1: EXTRACT
    # ──────────────────────────────────────────
    def extract(self) -> Dict[str, pd.DataFrame]:
        """
        Executes all three SQL extraction queries and returns raw DataFrames.

        Each query applies:
        - Type normalization (CAST, LOWER, UPPER, TRIM)
        - Deduplication (ROW_NUMBER for app_store)
        - Business enrichment (revenue tiers, risk scores, engagement)
        - Window functions (running totals, session ranks, LTV)

        Returns
        -------
        dict
            Keys: 'app_store', 'streaming', 'billing'
            Values: pd.DataFrame with extracted and SQL-enriched records.

        Raises
        ------
        FileNotFoundError
            If SQL files or database are not found.
        sqlite3.OperationalError
            If SQL queries fail due to schema mismatch.
        """
        self._log("info", "extract", "=" * 55)
        self._log("info", "extract", "  STAGE 1: EXTRACT")
        self._log("info", "extract", "=" * 55)

        sql_map = {
            "app_store" : "01_extract_app_store.sql",
            "streaming" : "02_extract_streaming.sql",
            "billing"   : "03_extract_billing.sql",
        }

        extracted = {}
        for source, sql_file in sql_map.items():
            self._log("info", "extract", f"Loading SQL: {sql_file}")
            query = self._load_sql(sql_file)

            self._log("info", "extract", f"Executing query for source: {source}")
            df = self._execute_sql(query, stage="extract")

            extracted[source] = df
            self._log("info", "extract",
                      f"  {source}: {len(df):,} rows × {len(df.columns)} columns extracted")

        self._log("info", "extract", "Extract stage complete.")
        return extracted

    # ──────────────────────────────────────────
    # STAGE 2: TRANSFORM
    # ──────────────────────────────────────────
    def transform(
        self, extracted: Dict[str, pd.DataFrame]
    ) -> pd.DataFrame:
        """
        Applies Python-side cleaning and feature engineering to each source,
        then unifies all three into a single analysis-ready DataFrame.

        Transformations applied per source
        -----------------------------------
        App Store:
          - Cap revenue outliers at REVENUE_OUTLIER_CAP (USD 500)
          - Parse event_date to datetime
          - Engineer is_monetized flag
          - Engineer app_major_version from semantic version string

        Streaming:
          - Cap duration outliers at DURATION_OUTLIER_CAP (2 hours)
          - Parse session_start to datetime
          - Engineer engagement_tier from engagement_score percentile
          - Engineer is_power_user flag (top 10% by total seconds)

        Billing:
          - Impute missing payment_method with mode
          - Parse billing_date to datetime
          - Engineer is_high_value flag (LTV > median LTV)
          - Engineer churn_risk flag from payment_risk_score

        Unification:
          - Extracts one canonical row per user_id per source
          - Merges on user_id with outer join to preserve all users
          - Adds data_sources column indicating which sources a user appears in

        Parameters
        ----------
        extracted : dict
            Output from extract() — keys: 'app_store', 'streaming', 'billing'.

        Returns
        -------
        pd.DataFrame
            Unified dataset with one row per user_id, combining features
            from all three sources. Users appearing in multiple sources
            are merged; users in only one source have NaN for other columns.
        """
        self._log("info", "transform", "=" * 55)
        self._log("info", "transform", "  STAGE 2: TRANSFORM")
        self._log("info", "transform", "=" * 55)

        # ── 2a: App Store Transformations ──────────────────────
        self._log("info", "transform", "Transforming: app_store_events")
        df_app = extracted["app_store"].copy()

        # Cap revenue outliers
        n_outliers = (df_app["revenue_usd"] > REVENUE_OUTLIER_CAP).sum()
        if n_outliers > 0:
            self._log("warning", "transform",
                      f"  Revenue outliers capped at ${REVENUE_OUTLIER_CAP}: "
                      f"{n_outliers} rows")
        df_app["revenue_usd"] = df_app["revenue_usd"].clip(upper=REVENUE_OUTLIER_CAP)

        # Parse dates
        df_app["event_date"] = pd.to_datetime(df_app["event_date"], errors="coerce")

        # Feature: is_monetized
        df_app["is_monetized"] = (df_app["revenue_usd"] > 0).astype(int)

        # Feature: app_major_version
        df_app["app_major_version"] = (
            df_app["app_version"]
            .str.split(".")
            .str[0]
            .astype(float, errors="ignore")
        )

        # User-level summary from App Store
        app_summary = df_app.groupby("user_id").agg(
            app_total_revenue     = ("revenue_usd",      "sum"),
            app_total_events      = ("event_id",         "count"),
            app_purchase_count    = ("is_monetized",     "sum"),
            app_unique_apps       = ("app_id",           "nunique"),
            app_primary_device    = ("device_type",      lambda x: x.mode()[0]),
            app_primary_country   = ("country_code",     lambda x: x.mode()[0] if x.notna().any() else np.nan),
            app_last_event_date   = ("event_date",       "max"),
        ).reset_index()

        app_summary["app_total_revenue"]  = app_summary["app_total_revenue"].round(2)
        app_summary["app_conversion_rate"] = (
            app_summary["app_purchase_count"] / app_summary["app_total_events"]
        ).round(4)

        self._log("info", "transform",
                  f"  App Store summary: {len(app_summary):,} unique users")

        # ── 2b: Streaming Transformations ──────────────────────
        self._log("info", "transform", "Transforming: streaming_sessions")
        df_str = extracted["streaming"].copy()

        # Cap duration outliers
        n_dur_outliers = (df_str["duration_seconds"] > DURATION_OUTLIER_CAP).sum()
        if n_dur_outliers > 0:
            self._log("warning", "transform",
                      f"  Duration outliers capped at {DURATION_OUTLIER_CAP}s: "
                      f"{n_dur_outliers} rows")
        df_str["duration_seconds"] = df_str["duration_seconds"].clip(
            upper=DURATION_OUTLIER_CAP
        )

        # Parse dates
        df_str["session_start"] = pd.to_datetime(
            df_str["session_start"], errors="coerce"
        )

        # Feature: engagement_tier (based on percentile)
        q33 = df_str["engagement_score"].quantile(0.33)
        q66 = df_str["engagement_score"].quantile(0.66)
        df_str["engagement_tier"] = pd.cut(
            df_str["engagement_score"],
            bins=[-np.inf, q33, q66, np.inf],
            labels=["low", "medium", "high"]
        )

        # User-level summary from Streaming
        str_summary = df_str.groupby("user_id").agg(
            stream_total_seconds    = ("duration_seconds",    "sum"),
            stream_total_sessions   = ("session_id",          "count"),
            stream_completion_rate  = ("completed",           "mean"),
            stream_avg_skip_count   = ("skip_count",          "mean"),
            stream_primary_content  = ("content_type",        lambda x: x.mode()[0]),
            stream_primary_device   = ("device_type",         lambda x: x.mode()[0]),
            stream_avg_engagement   = ("engagement_score",    "mean"),
        ).reset_index()

        # Feature: is_power_user (top 10% by total listening time)
        threshold = str_summary["stream_total_seconds"].quantile(0.90)
        str_summary["stream_is_power_user"] = (
            str_summary["stream_total_seconds"] >= threshold
        ).astype(int)

        str_summary["stream_total_minutes"] = (
            str_summary["stream_total_seconds"] / 60
        ).round(2)
        str_summary["stream_completion_rate"] = (
            str_summary["stream_completion_rate"].round(4)
        )
        str_summary["stream_avg_engagement"] = (
            str_summary["stream_avg_engagement"].round(4)
        )

        self._log("info", "transform",
                  f"  Streaming summary: {len(str_summary):,} unique users "
                  f"({str_summary['stream_is_power_user'].sum():,} power users)")

        # ── 2c: Billing Transformations ────────────────────────
        self._log("info", "transform", "Transforming: subscription_billing")
        df_bil = extracted["billing"].copy()

        # Impute missing payment_method
        n_null_pm = df_bil["payment_method"].isna().sum()
        if n_null_pm > 0:
            mode_pm = df_bil["payment_method"].mode()[0]
            df_bil["payment_method"] = df_bil["payment_method"].fillna(mode_pm)
            self._log("warning", "transform",
                      f"  payment_method nulls imputed with mode "
                      f"('{mode_pm}'): {n_null_pm} rows")

        # Parse dates
        df_bil["billing_date"] = pd.to_datetime(
            df_bil["billing_date"], errors="coerce"
        )

        # Feature: churn_risk
        df_bil["churn_risk"] = (df_bil["payment_risk_score"] >= 2).astype(int)

        # User-level summary from Billing
        bil_summary = df_bil.groupby("user_id").agg(
            billing_plan_type         = ("plan_type",             lambda x: x.mode()[0]),
            billing_total_paid        = ("billing_amount_usd",    "sum"),
            billing_total_records     = ("billing_id",            "count"),
            billing_failed_count      = ("billing_status",        lambda x: (x == "failed").sum()),
            billing_lifetime_revenue  = ("user_lifetime_revenue", "max"),
            billing_avg_amount        = ("user_avg_billing",      "mean"),
            billing_months_subscribed = ("months_subscribed",     "max"),
            billing_churn_risk        = ("churn_risk",            "max"),
            billing_payment_method    = ("payment_method",        lambda x: x.mode()[0]),
            billing_is_trial          = ("trial",                 "max"),
        ).reset_index()

        # Feature: is_high_value (LTV > median)
        median_ltv = bil_summary["billing_lifetime_revenue"].median()
        bil_summary["billing_is_high_value"] = (
            bil_summary["billing_lifetime_revenue"] > median_ltv
        ).astype(int)

        bil_summary["billing_total_paid"] = bil_summary["billing_total_paid"].round(2)
        bil_summary["billing_avg_amount"] = bil_summary["billing_avg_amount"].round(2)

        self._log("info", "transform",
                  f"  Billing summary: {len(bil_summary):,} unique users "
                  f"({bil_summary['billing_is_high_value'].sum():,} high-value)")

        # ── 2d: Unification ────────────────────────────────────
        self._log("info", "transform", "Unifying three sources on user_id...")

        unified = (
            app_summary
            .merge(str_summary, on="user_id", how="outer")
            .merge(bil_summary, on="user_id", how="outer")
        )

        # Add data_sources column — which sources does each user appear in
        unified["in_app_store"]  = unified["app_total_events"].notna().astype(int)
        unified["in_streaming"]  = unified["stream_total_sessions"].notna().astype(int)
        unified["in_billing"]    = unified["billing_total_records"].notna().astype(int)
        unified["data_sources"]  = (
            unified["in_app_store"].astype(str) + "_" +
            unified["in_streaming"].astype(str) + "_" +
            unified["in_billing"].astype(str)
        )
        unified["source_count"]  = (
            unified["in_app_store"] +
            unified["in_streaming"] +
            unified["in_billing"]
        )

        # Add pipeline metadata
        unified["etl_run_id"]       = self.run_id
        unified["etl_processed_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        self._log("info", "transform",
                  f"  Unified dataset: {len(unified):,} users × "
                  f"{len(unified.columns)} columns")
        self._log("info", "transform",
                  f"  Users in all 3 sources: "
                  f"{(unified['source_count'] == 3).sum():,}")
        self._log("info", "transform", "Transform stage complete.")

        return unified

    # ──────────────────────────────────────────
    # STAGE 3: LOAD
    # ──────────────────────────────────────────
    def load(self, unified: pd.DataFrame) -> Dict[str, str]:
        """
        Saves the unified DataFrame to Parquet and CSV formats.

        Parquet is the primary output format — columnar storage with
        schema preservation, optimal for downstream analytics tools.
        CSV is saved as a secondary format for human inspection and
        compatibility with BI tools (Power BI, Tableau).

        Parameters
        ----------
        unified : pd.DataFrame
            Unified dataset from transform().

        Returns
        -------
        dict
            Keys: 'parquet_path', 'csv_path'
            Values: str paths to saved files.
        """
        self._log("info", "load", "=" * 55)
        self._log("info", "load", "  STAGE 3: LOAD")
        self._log("info", "load", "=" * 55)

        version = "v1"
        parquet_path = str(
            self.out_dir / f"unified_dataset_{version}_{self.run_id}.parquet"
        )
        csv_path = str(
            self.out_dir / f"unified_dataset_{version}_{self.run_id}.csv"
        )

        # Save Parquet (primary)
        unified.to_parquet(parquet_path, index=False, engine="pyarrow")
        pq_size_kb = os.path.getsize(parquet_path) / 1024
        self._log("info", "load",
                  f"  Parquet saved: {parquet_path} ({pq_size_kb:,.1f} KB)")

        # Save CSV (secondary)
        unified.to_csv(csv_path, index=False, encoding="utf-8")
        csv_size_kb = os.path.getsize(csv_path) / 1024
        self._log("info", "load",
                  f"  CSV saved: {csv_path} ({csv_size_kb:,.1f} KB)")

        self._log("info", "load", "Load stage complete.")
        return {"parquet_path": parquet_path, "csv_path": csv_path}

    # ──────────────────────────────────────────
    # STAGE 4: VALIDATE
    # ──────────────────────────────────────────
    def validate(self, unified: pd.DataFrame) -> Dict:
        """
        Measures data quality across five standard dimensions and
        produces a structured quality report.

        Dimensions
        ----------
        Completeness : % of rows with no nulls in critical columns.
                       Critical columns: user_id, etl_run_id, source_count.
        Uniqueness   : % of unique user_id values (no duplicates).
        Consistency  : % of rows where source_count is in valid range [1, 3].
        Timeliness   : % of rows with etl_processed_at matching today's date.
        Validity     : % of rows where data_sources matches expected pattern.

        Parameters
        ----------
        unified : pd.DataFrame
            Unified dataset from transform().

        Returns
        -------
        dict
            Keys:
              'completeness', 'uniqueness', 'consistency',
              'timeliness', 'validity' — each a float (0–1).
              'overall_score'  — weighted average (float 0–1).
              'passed'         — bool, True if overall_score >= QUALITY_THRESHOLD.
              'report_text'    — formatted string for display.
        """
        self._log("info", "validate", "=" * 55)
        self._log("info", "validate", "  STAGE 4: VALIDATE")
        self._log("info", "validate", "=" * 55)

        n = len(unified)
        today = datetime.now().strftime("%Y-%m-%d")

        # ── Completeness ──────────────────────────────────────
        critical_cols = ["user_id", "etl_run_id", "source_count"]
        completeness = (
            unified[critical_cols].notna().all(axis=1).sum() / n
        )

        # ── Uniqueness ────────────────────────────────────────
        uniqueness = unified["user_id"].nunique() / n

        # ── Consistency ───────────────────────────────────────
        consistency = (
            unified["source_count"].between(1, 3).sum() / n
        )

        # ── Timeliness ────────────────────────────────────────
        timeliness = (
            unified["etl_processed_at"].str.startswith(today).sum() / n
        )

        # ── Validity ──────────────────────────────────────────
        valid_pattern = unified["data_sources"].str.match(r"^[01]_[01]_[01]$")
        validity = valid_pattern.sum() / n

        # ── Overall score (equal weights) ─────────────────────
        scores = {
            "completeness": completeness,
            "uniqueness"  : uniqueness,
            "consistency" : consistency,
            "timeliness"  : timeliness,
            "validity"    : validity,
        }
        overall = np.mean(list(scores.values()))
        passed  = overall >= QUALITY_THRESHOLD

        # ── Report text ───────────────────────────────────────
        sep  = "=" * 52
        sep2 = "-" * 52
        status = "✓ PIPELINE APPROVED" if passed else "✗ PIPELINE FAILED"

        report_lines = [
            sep,
            f"  DATA QUALITY REPORT — {self.run_id}",
            sep,
            f"  Rows evaluated   : {n:,}",
            sep2,
        ]
        for dim, score in scores.items():
            icon = "✓ PASS" if score >= QUALITY_THRESHOLD else "✗ FAIL"
            report_lines.append(
                f"  {dim.capitalize():<15}: {score * 100:>6.2f}%  {icon}"
            )
        report_lines += [
            sep2,
            f"  OVERALL SCORE    : {overall * 100:>6.2f}%  {status}",
            sep,
        ]
        report_text = "\n".join(report_lines)

        # Log each dimension
        for dim, score in scores.items():
            level = "info" if score >= QUALITY_THRESHOLD else "warning"
            self._log(level, "validate",
                      f"  {dim.capitalize()}: {score * 100:.2f}%")

        self._log("info" if passed else "warning", "validate",
                  f"  OVERALL: {overall * 100:.2f}% — {status}")
        self._log("info", "validate", "Validate stage complete.")

        return {
            **scores,
            "overall_score": overall,
            "passed"       : passed,
            "report_text"  : report_text,
        }

    # ──────────────────────────────────────────
    # ORCHESTRATOR: RUN
    # ──────────────────────────────────────────
    def run(self) -> Dict:
        """
        Executes the full ETL pipeline: Extract → Transform → Load → Validate.

        Records wall-clock timing for each stage and overall pipeline.
        Stores all results in self.results for post-run inspection.

        Returns
        -------
        dict
            Contains:
              'extracted'      : dict of raw DataFrames per source
              'unified'        : pd.DataFrame — final unified dataset
              'output_paths'   : dict with 'parquet_path' and 'csv_path'
              'quality_report' : dict with quality scores and report text
              'timing'         : dict with stage durations in seconds
              'run_id'         : str — pipeline execution identifier
        """
        pipeline_start = datetime.now()

        self._log("info", "pipeline", "=" * 55)
        self._log("info", "pipeline", "  CASE 05 — ETL PIPELINE STARTING")
        self._log("info", "pipeline", f"  Run ID : {self.run_id}")
        self._log("info", "pipeline", f"  DB     : {self.db_path}")
        self._log("info", "pipeline", "=" * 55)

        timing = {}

        # ── Extract ───────────────────────────────────────────
        t0 = datetime.now()
        extracted = self.extract()
        timing["extract"] = (datetime.now() - t0).total_seconds()
        self._log("info", "pipeline",
                  f"  Extract completed in {timing['extract']:.2f}s")

        # ── Transform ─────────────────────────────────────────
        t0 = datetime.now()
        unified = self.transform(extracted)
        timing["transform"] = (datetime.now() - t0).total_seconds()
        self._log("info", "pipeline",
                  f"  Transform completed in {timing['transform']:.2f}s")

        # ── Load ──────────────────────────────────────────────
        t0 = datetime.now()
        output_paths = self.load(unified)
        timing["load"] = (datetime.now() - t0).total_seconds()
        self._log("info", "pipeline",
                  f"  Load completed in {timing['load']:.2f}s")

        # ── Validate ──────────────────────────────────────────
        t0 = datetime.now()
        quality_report = self.validate(unified)
        timing["validate"] = (datetime.now() - t0).total_seconds()
        self._log("info", "pipeline",
                  f"  Validate completed in {timing['validate']:.2f}s")

        # ── Summary ───────────────────────────────────────────
        total_seconds = (datetime.now() - pipeline_start).total_seconds()
        timing["total"] = total_seconds

        self._log("info", "pipeline", "=" * 55)
        self._log("info", "pipeline", "  PIPELINE COMPLETE")
        self._log("info", "pipeline",
                  f"  Total time : {total_seconds:.2f}s")
        self._log("info", "pipeline",
                  f"  Output     : {output_paths['parquet_path']}")
        self._log("info", "pipeline",
                  f"  Status     : "
                  f"{'APPROVED' if quality_report['passed'] else 'FAILED'}")
        self._log("info", "pipeline", "=" * 55)

        self.results = {
            "extracted"     : extracted,
            "unified"       : unified,
            "output_paths"  : output_paths,
            "quality_report": quality_report,
            "timing"        : timing,
            "run_id"        : self.run_id,
        }
        return self.results

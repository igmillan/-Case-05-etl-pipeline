"""
generate_data.py
================
Case 05 — Automated ETL Pipeline: Apple Product Signals Unification
Author : Israel Gómez Millán
Contact: igm4487@gmail.com | linkedin.com/in/igm4487

Purpose
-------
Generates three synthetic data sources that simulate Apple's product signal
ecosystem. Each source represents a distinct business domain with its own
schema, granularity, and data quality characteristics (including realistic
anomalies that the ETL pipeline must detect and handle).

Sources
-------
  Source A — app_store_events     : Transactional, daily granularity
  Source B — streaming_sessions   : Behavioral, session granularity
  Source C — subscription_billing : Financial, monthly granularity

Usage
-----
  # Full dataset (500,000 records) — recommended for local/Colab execution
  python generate_data.py

  # Reduced dataset (10,000 records) — for notebook execution environment
  python generate_data.py --n 10000

  # Custom seed for reproducibility
  python generate_data.py --n 50000 --seed 42

Output
------
  data/app_store_events.csv       (~50% of N)
  data/streaming_sessions.csv     (~35% of N)
  data/subscription_billing.csv   (~15% of N)
  data/apple_signals.db           SQLite database with all three tables

Governance
----------
  SEED        = 42 (global reproducibility standard across all cases)
  NULL rate   = ~2% per source (realistic data quality imperfection)
  Anomaly rate= ~1% per source (outliers for pipeline validation)
"""

import argparse
import logging
import os
import random
import sqlite3
import sys
from datetime import datetime, timedelta

import numpy as np
import pandas as pd

# ─────────────────────────────────────────────
# CONSTANTS
# ─────────────────────────────────────────────
SEED          = 42
DEFAULT_N     = 500_000
LOG_FORMAT    = "%(asctime)s | %(levelname)-8s | generate | %(message)s"
DATE_FORMAT   = "%Y-%m-%d %H:%M:%S"
DATE_START    = datetime(2023, 1, 1)
DATE_END      = datetime(2024, 12, 31)

# Apple product catalog (simulated)
APP_IDS = [f"APP{str(i).zfill(5)}" for i in range(1, 501)]          # 500 apps
COUNTRIES = ["US", "GB", "DE", "FR", "JP", "CA", "AU", "MX", "BR", "IN"]
EVENT_TYPES = ["download", "purchase", "update", "refund", "review"]
STREAMING_CONTENT = ["music", "podcast", "audiobook", "radio"]
PLAN_TYPES = ["individual", "family", "student", "enterprise"]
BILLING_STATUS = ["paid", "failed", "pending", "refunded"]
DEVICES = ["iPhone", "iPad", "Mac", "Apple Watch", "Apple TV"]

# ─────────────────────────────────────────────
# LOGGING SETUP
# ─────────────────────────────────────────────
def setup_logger() -> logging.Logger:
    """
    Configures and returns the module-level logger.

    Returns
    -------
    logging.Logger
        Logger instance with console handler at INFO level.
    """
    logging.basicConfig(
        level=logging.INFO,
        format=LOG_FORMAT,
        datefmt=DATE_FORMAT,
        handlers=[logging.StreamHandler(sys.stdout)]
    )
    return logging.getLogger("generate_data")


# ─────────────────────────────────────────────
# HELPER FUNCTIONS
# ─────────────────────────────────────────────
def random_dates(start: datetime, end: datetime, n: int) -> pd.Series:
    """
    Generates a Series of random datetime values between start and end.

    Parameters
    ----------
    start : datetime
        Lower bound of the date range (inclusive).
    end : datetime
        Upper bound of the date range (inclusive).
    n : int
        Number of dates to generate.

    Returns
    -------
    pd.Series
        Series of datetime objects with length n.
    """
    delta_seconds = int((end - start).total_seconds())
    offsets = np.random.randint(0, delta_seconds, size=n)
    return pd.Series([start + timedelta(seconds=int(s)) for s in offsets])


def inject_nulls(df: pd.DataFrame, columns: list, rate: float = 0.02) -> pd.DataFrame:
    """
    Injects NULL values into specified columns at a given rate.
    Simulates realistic data quality imperfections from upstream systems.

    Parameters
    ----------
    df : pd.DataFrame
        Input DataFrame to modify (copy is made internally).
    columns : list
        Column names where nulls will be injected.
    rate : float, optional
        Proportion of rows to nullify per column (default: 0.02 = 2%).

    Returns
    -------
    pd.DataFrame
        DataFrame with nulls injected in the specified columns.
    """
    df = df.copy()
    n_nulls = int(len(df) * rate)
    for col in columns:
        if col in df.columns:
            null_indices = np.random.choice(df.index, size=n_nulls, replace=False)
            df.loc[null_indices, col] = np.nan
    return df


def inject_anomalies(df: pd.DataFrame, column: str, rate: float = 0.01,
                     multiplier: float = 10.0) -> pd.DataFrame:
    """
    Injects outlier values into a numeric column to simulate anomalies.
    These will be flagged by the ETL pipeline's validation layer.

    Parameters
    ----------
    df : pd.DataFrame
        Input DataFrame to modify.
    column : str
        Numeric column where outliers will be injected.
    rate : float, optional
        Proportion of rows to affect (default: 0.01 = 1%).
    multiplier : float, optional
        Factor by which to multiply existing values (default: 10.0).

    Returns
    -------
    pd.DataFrame
        DataFrame with outlier values injected.
    """
    df = df.copy()
    n_anomalies = int(len(df) * rate)
    anomaly_indices = np.random.choice(df.index, size=n_anomalies, replace=False)
    df.loc[anomaly_indices, column] = df.loc[anomaly_indices, column] * multiplier
    return df


# ─────────────────────────────────────────────
# SOURCE A — APP STORE EVENTS
# ─────────────────────────────────────────────
def generate_app_store_events(n: int, logger: logging.Logger) -> pd.DataFrame:
    """
    Generates synthetic App Store transactional events.

    Schema
    ------
    event_id      : str  — Unique identifier (EVT + zero-padded integer)
    user_id       : str  — User identifier (USR + zero-padded integer)
    app_id        : str  — App identifier from APP catalog
    event_type    : str  — One of: download, purchase, update, refund, review
    revenue_usd   : float— Transaction amount in USD (0 for non-purchase events)
    event_date    : datetime — When the event occurred
    country_code  : str  — ISO 2-letter country code
    device_type   : str  — Apple device used
    app_version   : str  — Semantic version string (major.minor.patch)
    rating        : float— User rating (1–5), only for review events

    Data Quality Characteristics
    ----------------------------
    - ~2% null rate in revenue_usd and country_code (upstream system gaps)
    - ~1% anomaly rate in revenue_usd (outlier purchases)
    - ~0.5% duplicate event_ids (simulates retry logic errors)

    Parameters
    ----------
    n : int
        Number of records to generate.
    logger : logging.Logger
        Logger instance for progress reporting.

    Returns
    -------
    pd.DataFrame
        App Store events dataset with n rows (before duplicate injection).
    """
    logger.info(f"Generating Source A — app_store_events: {n:,} records")

    n_users = max(1000, n // 10)

    event_types = np.random.choice(
        EVENT_TYPES,
        size=n,
        p=[0.40, 0.30, 0.15, 0.08, 0.07]   # realistic distribution
    )

    # Revenue: only purchase events have non-zero revenue
    revenue = np.where(
        event_types == "purchase",
        np.random.lognormal(mean=2.5, sigma=1.2, size=n).round(2),
        0.0
    )

    # Ratings: only review events have ratings
    ratings = np.where(
        event_types == "review",
        np.random.choice([1.0, 2.0, 3.0, 4.0, 5.0], size=n,
                         p=[0.05, 0.08, 0.15, 0.32, 0.40]),
        np.nan
    )

    # App versions (semantic versioning)
    major = np.random.randint(1, 6, size=n)
    minor = np.random.randint(0, 20, size=n)
    patch = np.random.randint(0, 10, size=n)
    versions = [f"{ma}.{mi}.{pa}" for ma, mi, pa in zip(major, minor, patch)]

    df = pd.DataFrame({
        "event_id"    : [f"EVT{str(i).zfill(8)}" for i in range(1, n + 1)],
        "user_id"     : [f"USR{str(np.random.randint(1, n_users + 1)).zfill(7)}"
                         for _ in range(n)],
        "app_id"      : np.random.choice(APP_IDS, size=n),
        "event_type"  : event_types,
        "revenue_usd" : revenue,
        "event_date"  : random_dates(DATE_START, DATE_END, n),
        "country_code": np.random.choice(COUNTRIES, size=n,
                                          p=[0.40, 0.10, 0.08, 0.08, 0.10,
                                             0.07, 0.05, 0.05, 0.04, 0.03]),
        "device_type" : np.random.choice(DEVICES, size=n,
                                          p=[0.50, 0.20, 0.15, 0.08, 0.07]),
        "app_version" : versions,
        "rating"      : ratings,
    })

    # Inject data quality issues
    df = inject_nulls(df, ["revenue_usd", "country_code"], rate=0.02)
    df = inject_anomalies(df, "revenue_usd", rate=0.01, multiplier=15.0)

    # Inject ~0.5% duplicate event_ids (simulates retry errors)
    n_dupes = int(n * 0.005)
    dupe_rows = df.sample(n=n_dupes, random_state=SEED).copy()
    df = pd.concat([df, dupe_rows], ignore_index=True)

    logger.info(f"  Source A complete: {len(df):,} rows "
                f"(includes {n_dupes:,} injected duplicates)")
    return df


# ─────────────────────────────────────────────
# SOURCE B — STREAMING SESSIONS
# ─────────────────────────────────────────────
def generate_streaming_sessions(n: int, logger: logging.Logger) -> pd.DataFrame:
    """
    Generates synthetic Apple Music / Podcast streaming session data.

    Schema
    ------
    session_id        : str   — Unique session identifier (SES + zero-padded)
    user_id           : str   — User identifier (shared with app_store_events)
    content_type      : str   — music, podcast, audiobook, radio
    content_id        : str   — Content identifier (CNT + zero-padded)
    duration_seconds  : int   — Length of session in seconds
    session_start     : datetime — When session began
    session_end       : datetime — Derived from start + duration
    device_type       : str   — Apple device used
    country_code      : str   — ISO 2-letter country code
    completed         : bool  — Whether content was played to completion
    skip_count        : int   — Number of skips during session

    Data Quality Characteristics
    ----------------------------
    - ~2% null rate in duration_seconds (network drop events)
    - ~1% anomaly rate in duration_seconds (multi-hour outliers)
    - ~1% sessions with session_end before session_start (clock skew)

    Parameters
    ----------
    n : int
        Number of records to generate.
    logger : logging.Logger
        Logger instance for progress reporting.

    Returns
    -------
    pd.DataFrame
        Streaming sessions dataset with n rows.
    """
    logger.info(f"Generating Source B — streaming_sessions: {n:,} records")

    n_users  = max(1000, n // 8)
    n_content = max(500, n // 50)

    # Duration: lognormal to simulate realistic listening patterns
    # Median ~4 minutes, long tail for podcasts/audiobooks
    duration_seconds = np.random.lognormal(mean=5.5, sigma=1.0, size=n).astype(int)
    duration_seconds = np.clip(duration_seconds, 30, 14400)  # 30s to 4 hours

    session_starts = random_dates(DATE_START, DATE_END, n)
    session_ends   = session_starts + pd.to_timedelta(duration_seconds, unit="s")

    content_types = np.random.choice(
        STREAMING_CONTENT, size=n,
        p=[0.55, 0.25, 0.10, 0.10]
    )

    # Completion rate varies by content type
    completed = np.where(
        content_types == "music",
        np.random.choice([True, False], size=n, p=[0.75, 0.25]),
        np.random.choice([True, False], size=n, p=[0.60, 0.40])
    )

    skip_count = np.where(
        completed,
        np.random.poisson(lam=1.2, size=n),
        np.random.poisson(lam=3.5, size=n)
    )

    df = pd.DataFrame({
        "session_id"      : [f"SES{str(i).zfill(9)}" for i in range(1, n + 1)],
        "user_id"         : [f"USR{str(np.random.randint(1, n_users + 1)).zfill(7)}"
                             for _ in range(n)],
        "content_type"    : content_types,
        "content_id"      : [f"CNT{str(np.random.randint(1, n_content + 1)).zfill(6)}"
                             for _ in range(n)],
        "duration_seconds": duration_seconds,
        "session_start"   : session_starts,
        "session_end"     : session_ends,
        "device_type"     : np.random.choice(DEVICES, size=n,
                                              p=[0.35, 0.15, 0.20, 0.20, 0.10]),
        "country_code"    : np.random.choice(COUNTRIES, size=n,
                                              p=[0.38, 0.10, 0.09, 0.09, 0.11,
                                                 0.06, 0.05, 0.05, 0.04, 0.03]),
        "completed"       : completed.astype(bool),
        "skip_count"      : skip_count.astype(int),
    })

    # Inject data quality issues
    df = inject_nulls(df, ["duration_seconds"], rate=0.02)
    df = inject_anomalies(df, "duration_seconds", rate=0.01, multiplier=20.0)

    # Inject ~1% clock skew (session_end before session_start)
    n_skew = int(n * 0.01)
    skew_idx = np.random.choice(df.index, size=n_skew, replace=False)
    df.loc[skew_idx, "session_end"] = (
        df.loc[skew_idx, "session_start"] - timedelta(minutes=5)
    )

    logger.info(f"  Source B complete: {len(df):,} rows "
                f"(includes {n_skew:,} injected clock-skew anomalies)")
    return df


# ─────────────────────────────────────────────
# SOURCE C — SUBSCRIPTION BILLING
# ─────────────────────────────────────────────
def generate_subscription_billing(n: int, logger: logging.Logger) -> pd.DataFrame:
    """
    Generates synthetic Apple subscription billing records.

    Schema
    ------
    billing_id        : str   — Unique billing record identifier (BIL + zero-padded)
    user_id           : str   — User identifier (shared with other sources)
    plan_type         : str   — individual, family, student, enterprise
    billing_amount_usd: float — Amount charged in USD
    billing_date      : datetime — When billing occurred
    billing_status    : str   — paid, failed, pending, refunded
    renewal_date      : datetime — Next billing date (billing_date + 30 days)
    payment_method    : str   — credit_card, debit_card, apple_pay, gift_card
    country_code      : str   — ISO 2-letter country code
    trial             : bool  — Whether this is a trial period record
    months_subscribed : int   — Cumulative months as subscriber

    Data Quality Characteristics
    ----------------------------
    - ~2% null rate in billing_amount_usd and payment_method
    - ~1% anomaly rate in billing_amount_usd (negative charges = system errors)
    - ~0.3% records with renewal_date before billing_date

    Parameters
    ----------
    n : int
        Number of records to generate.
    logger : logging.Logger
        Logger instance for progress reporting.

    Returns
    -------
    pd.DataFrame
        Subscription billing dataset with n rows.
    """
    logger.info(f"Generating Source C — subscription_billing: {n:,} records")

    n_users = max(500, n // 5)

    plan_types = np.random.choice(
        PLAN_TYPES, size=n,
        p=[0.55, 0.25, 0.12, 0.08]
    )

    # Pricing by plan type
    plan_prices = {
        "individual": 9.99,
        "family"    : 14.99,
        "student"   : 4.99,
        "enterprise": 24.99,
    }
    billing_amounts = np.array([
        plan_prices[p] * np.random.uniform(0.95, 1.05)  # slight variation for currency
        for p in plan_types
    ]).round(2)

    billing_dates  = random_dates(DATE_START, DATE_END, n)
    renewal_dates  = billing_dates + pd.to_timedelta(30, unit="D")

    billing_statuses = np.random.choice(
        BILLING_STATUS, size=n,
        p=[0.88, 0.06, 0.04, 0.02]
    )

    # Failed billing → amount set to 0
    billing_amounts = np.where(
        billing_statuses == "failed", 0.0, billing_amounts
    )

    payment_methods = np.random.choice(
        ["credit_card", "debit_card", "apple_pay", "gift_card"],
        size=n,
        p=[0.35, 0.20, 0.38, 0.07]
    )

    months_subscribed = np.random.negative_binomial(n=3, p=0.15, size=n)
    months_subscribed = np.clip(months_subscribed, 1, 60)

    trial = np.where(months_subscribed == 1,
                     np.random.choice([True, False], size=n, p=[0.30, 0.70]),
                     False)

    df = pd.DataFrame({
        "billing_id"         : [f"BIL{str(i).zfill(9)}" for i in range(1, n + 1)],
        "user_id"            : [f"USR{str(np.random.randint(1, n_users + 1)).zfill(7)}"
                                for _ in range(n)],
        "plan_type"          : plan_types,
        "billing_amount_usd" : billing_amounts,
        "billing_date"       : billing_dates,
        "billing_status"     : billing_statuses,
        "renewal_date"       : renewal_dates,
        "payment_method"     : payment_methods,
        "country_code"       : np.random.choice(COUNTRIES, size=n,
                                                  p=[0.42, 0.10, 0.08, 0.08, 0.09,
                                                     0.06, 0.05, 0.05, 0.04, 0.03]),
        "trial"              : trial.astype(bool),
        "months_subscribed"  : months_subscribed.astype(int),
    })

    # Inject data quality issues
    df = inject_nulls(df, ["billing_amount_usd", "payment_method"], rate=0.02)
    df = inject_anomalies(df, "billing_amount_usd", rate=0.01, multiplier=-1.0)

    # Inject ~0.3% renewal_date before billing_date
    n_bad_dates = int(n * 0.003)
    bad_idx = np.random.choice(df.index, size=n_bad_dates, replace=False)
    df.loc[bad_idx, "renewal_date"] = (
        df.loc[bad_idx, "billing_date"] - timedelta(days=5)
    )

    logger.info(f"  Source C complete: {len(df):,} rows "
                f"(includes {n_bad_dates:,} injected date-order anomalies)")
    return df


# ─────────────────────────────────────────────
# PERSISTENCE — CSV + SQLITE
# ─────────────────────────────────────────────
def save_to_csv(df: pd.DataFrame, path: str, logger: logging.Logger) -> None:
    """
    Saves a DataFrame to CSV format with UTF-8 encoding.

    Parameters
    ----------
    df : pd.DataFrame
        DataFrame to save.
    path : str
        Destination file path (including filename and .csv extension).
    logger : logging.Logger
        Logger instance for progress reporting.
    """
    df.to_csv(path, index=False, encoding="utf-8")
    size_kb = os.path.getsize(path) / 1024
    logger.info(f"  Saved: {path} ({len(df):,} rows, {size_kb:,.1f} KB)")


def save_to_sqlite(dfs: dict, db_path: str, logger: logging.Logger) -> None:
    """
    Saves multiple DataFrames as tables in a SQLite database.
    Replaces existing tables if the database already exists.

    Parameters
    ----------
    dfs : dict
        Dictionary mapping table_name (str) → DataFrame.
    db_path : str
        Path to the SQLite database file (.db extension).
    logger : logging.Logger
        Logger instance for progress reporting.
    """
    logger.info(f"Writing SQLite database: {db_path}")
    conn = sqlite3.connect(db_path)

    for table_name, df in dfs.items():
        # Convert datetime columns to ISO string for SQLite compatibility
        df_sql = df.copy()
        for col in df_sql.select_dtypes(include=["datetime64[ns]", "datetimetz"]):
            df_sql[col] = df_sql[col].astype(str)

        df_sql.to_sql(table_name, conn, if_exists="replace", index=False)
        logger.info(f"  Table '{table_name}': {len(df_sql):,} rows loaded")

    conn.close()
    size_mb = os.path.getsize(db_path) / (1024 * 1024)
    logger.info(f"  SQLite database saved: {db_path} ({size_mb:.1f} MB)")


# ─────────────────────────────────────────────
# SUMMARY REPORT
# ─────────────────────────────────────────────
def print_summary(dfs: dict, logger: logging.Logger) -> None:
    """
    Prints a generation summary report with schema and quality statistics
    for each generated dataset.

    Parameters
    ----------
    dfs : dict
        Dictionary mapping source_name (str) → DataFrame.
    logger : logging.Logger
        Logger instance for output.
    """
    separator = "=" * 60
    logger.info(separator)
    logger.info("  DATA GENERATION SUMMARY")
    logger.info(separator)

    total_rows = 0
    for name, df in dfs.items():
        null_rate = df.isnull().mean().mean() * 100
        logger.info(f"  {name}")
        logger.info(f"    Rows      : {len(df):>10,}")
        logger.info(f"    Columns   : {len(df.columns):>10,}")
        logger.info(f"    Null rate : {null_rate:>9.2f}%")
        logger.info(f"    Columns   : {list(df.columns)}")
        total_rows += len(df)

    logger.info(separator)
    logger.info(f"  TOTAL ROWS GENERATED: {total_rows:,}")
    logger.info(f"  SEED used           : {SEED}")
    logger.info(separator)


# ─────────────────────────────────────────────
# ARGUMENT PARSING
# ─────────────────────────────────────────────
def parse_args() -> argparse.Namespace:
    """
    Parses command-line arguments for flexible dataset size configuration.

    Returns
    -------
    argparse.Namespace
        Parsed arguments with attributes: n, seed.
    """
    parser = argparse.ArgumentParser(
        description="Generate synthetic Apple product signal datasets for ETL pipeline."
    )
    parser.add_argument(
        "--n", type=int, default=DEFAULT_N,
        help=f"Total number of records to generate across all sources "
             f"(default: {DEFAULT_N:,}). Use --n 10000 for notebook execution."
    )
    parser.add_argument(
        "--seed", type=int, default=SEED,
        help=f"Random seed for reproducibility (default: {SEED})."
    )
    return parser.parse_args()


# ─────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────
def main() -> None:
    """
    Main entry point. Orchestrates data generation across all three sources,
    saves outputs to CSV and SQLite, and prints a summary report.
    """
    args   = parse_args()
    logger = setup_logger()

    # Apply seed globally
    np.random.seed(args.seed)
    random.seed(args.seed)

    logger.info("=" * 60)
    logger.info("  CASE 05 — ETL PIPELINE: DATA GENERATION")
    logger.info(f"  N = {args.n:,} | SEED = {args.seed}")
    logger.info("=" * 60)

    # Create output directory
    os.makedirs("data", exist_ok=True)

    # ── Proportional split across three sources ──────────────
    # Source A: 50% of N  (most granular — event-level)
    # Source B: 35% of N  (session-level)
    # Source C: 15% of N  (monthly billing — fewer records expected)
    n_a = int(args.n * 0.50)
    n_b = int(args.n * 0.35)
    n_c = args.n - n_a - n_b   # remainder to hit exact total

    # ── Generate ─────────────────────────────────────────────
    df_app_store  = generate_app_store_events(n_a, logger)
    df_streaming  = generate_streaming_sessions(n_b, logger)
    df_billing    = generate_subscription_billing(n_c, logger)

    # ── Save CSVs ─────────────────────────────────────────────
    logger.info("Saving CSV files...")
    save_to_csv(df_app_store, "data/app_store_events.csv",    logger)
    save_to_csv(df_streaming, "data/streaming_sessions.csv",  logger)
    save_to_csv(df_billing,   "data/subscription_billing.csv", logger)

    # ── Save SQLite ───────────────────────────────────────────
    save_to_sqlite(
        dfs={
            "app_store_events"    : df_app_store,
            "streaming_sessions"  : df_streaming,
            "subscription_billing": df_billing,
        },
        db_path="data/apple_signals.db",
        logger=logger,
    )

    # ── Summary ───────────────────────────────────────────────
    print_summary(
        dfs={
            "app_store_events"    : df_app_store,
            "streaming_sessions"  : df_streaming,
            "subscription_billing": df_billing,
        },
        logger=logger,
    )

    logger.info("Data generation complete. Ready for ETL pipeline execution.")


if __name__ == "__main__":
    main()

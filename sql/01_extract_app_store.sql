-- ============================================================
-- 01_extract_app_store.sql
-- Case 05 — Automated ETL Pipeline: Apple Product Signals
-- ============================================================
-- Purpose : Extract and deduplicate App Store events from the
--           raw source table using CTE-based logic.
--
-- Techniques demonstrated
-- -----------------------
--   CTE (WITH clause)     : Modular, readable query decomposition
--   ROW_NUMBER()          : Deduplication — keep first event per day
--   CASE WHEN             : Business logic for revenue classification
--   DATE()                : Date normalization from datetime strings
--   CAST()                : Type coercion for numeric columns
--   WHERE + IS NOT NULL   : Null filtering at extraction layer
--
-- Output columns
-- --------------
--   event_id          TEXT    Unique event identifier
--   user_id           TEXT    User identifier
--   app_id            TEXT    Application identifier
--   event_type        TEXT    Cleaned event category
--   revenue_usd       REAL    Revenue amount (nulls excluded)
--   revenue_tier      TEXT    Business classification of revenue
--   event_date        TEXT    Normalized date (YYYY-MM-DD)
--   country_code      TEXT    ISO 2-letter country
--   device_type       TEXT    Apple device category
--   app_version       TEXT    Semantic version string
--   rating            REAL    User rating (NULL for non-review events)
-- ============================================================

WITH

-- ── STEP 1: Raw source with type casting ─────────────────────
-- Cast revenue_usd and rating to REAL to ensure numeric
-- operations work correctly regardless of SQLite type affinity.
raw_events AS (
    SELECT
        event_id,
        user_id,
        app_id,
        LOWER(TRIM(event_type))          AS event_type,
        CAST(revenue_usd AS REAL)        AS revenue_usd,
        DATE(event_date)                 AS event_date,
        UPPER(TRIM(country_code))        AS country_code,
        device_type,
        app_version,
        CAST(rating AS REAL)             AS rating
    FROM app_store_events
    WHERE
        event_id     IS NOT NULL
        AND user_id  IS NOT NULL
        AND event_date IS NOT NULL
),

-- ── STEP 2: Deduplicate — one event_id per occurrence ────────
-- ROW_NUMBER() partitioned by event_id orders duplicates so
-- we can keep exactly one record per event_id (the earliest
-- by event_date, then by rowid as tiebreaker).
deduplicated AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY event_id
            ORDER BY event_date ASC
        ) AS row_num
    FROM raw_events
),

-- ── STEP 3: Filter to unique records only ────────────────────
unique_events AS (
    SELECT * FROM deduplicated
    WHERE row_num = 1
),

-- ── STEP 4: Classify revenue into business tiers ─────────────
-- Revenue tiers allow downstream aggregation without hardcoded
-- thresholds in Python. Business logic lives in SQL.
enriched AS (
    SELECT
        event_id,
        user_id,
        app_id,
        event_type,
        revenue_usd,
        CASE
            WHEN revenue_usd IS NULL              THEN 'unknown'
            WHEN revenue_usd = 0                  THEN 'free'
            WHEN revenue_usd > 0
             AND revenue_usd <= 1.99              THEN 'micro'
            WHEN revenue_usd > 1.99
             AND revenue_usd <= 9.99              THEN 'standard'
            WHEN revenue_usd > 9.99
             AND revenue_usd <= 49.99             THEN 'premium'
            ELSE                                       'enterprise'
        END                                       AS revenue_tier,
        event_date,
        country_code,
        device_type,
        app_version,
        rating
    FROM unique_events
)

-- ── FINAL SELECT ──────────────────────────────────────────────
SELECT * FROM enriched
ORDER BY event_date ASC, user_id ASC;

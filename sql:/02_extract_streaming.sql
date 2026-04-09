-- ============================================================
-- 02_extract_streaming.sql
-- Case 05 — Automated ETL Pipeline: Apple Product Signals
-- ============================================================
-- Purpose : Extract streaming sessions, fix clock-skew anomalies,
--           rank sessions by engagement, and classify content.
--
-- Techniques demonstrated
-- -----------------------
--   CTE (WITH clause)     : Multi-step transformation pipeline
--   CASE WHEN             : Clock-skew correction + content tier
--   JULIANDAY()           : Date arithmetic for duration validation
--   LAG()                 : Compare current session to previous
--   RANK()                : Rank users by total listening time
--   SUM() OVER()          : Running total within partition
--   COALESCE()            : Null-safe fallback values
--
-- Output columns
-- --------------
--   session_id            TEXT    Unique session identifier
--   user_id               TEXT    User identifier
--   content_type          TEXT    music / podcast / audiobook / radio
--   content_id            TEXT    Content identifier
--   duration_seconds      REAL    Cleaned duration (clock-skew fixed)
--   duration_minutes      REAL    Derived — duration in minutes
--   session_start         TEXT    Session start datetime
--   session_end           TEXT    Session end datetime (corrected)
--   device_type           TEXT    Apple device category
--   country_code          TEXT    ISO 2-letter country
--   completed             INT     1 if content completed, 0 otherwise
--   skip_count            INT     Number of skips in session
--   engagement_score      REAL    Composite: duration * completion rate
--   content_tier          TEXT    Business classification of content
--   user_total_seconds    REAL    Running total seconds per user
--   user_session_rank     INT     Session rank within user by duration
-- ============================================================

WITH

-- ── STEP 1: Raw source with type normalization ────────────────
raw_sessions AS (
    SELECT
        session_id,
        user_id,
        LOWER(TRIM(content_type))           AS content_type,
        content_id,
        CAST(duration_seconds AS REAL)      AS duration_seconds,
        session_start,
        session_end,
        device_type,
        UPPER(TRIM(country_code))           AS country_code,
        CAST(completed AS INTEGER)          AS completed,
        CAST(COALESCE(skip_count, 0) AS INTEGER) AS skip_count
    FROM streaming_sessions
    WHERE
        session_id    IS NOT NULL
        AND user_id   IS NOT NULL
        AND session_start IS NOT NULL
),

-- ── STEP 2: Fix clock-skew anomalies ─────────────────────────
-- When session_end < session_start (clock skew from mobile devices),
-- we derive a corrected end time using duration_seconds as ground truth.
-- JULIANDAY() converts datetime strings to fractional days for arithmetic.
clock_fixed AS (
    SELECT
        session_id,
        user_id,
        content_type,
        content_id,
        duration_seconds,
        session_start,
        CASE
            WHEN JULIANDAY(session_end) < JULIANDAY(session_start)
            THEN DATETIME(
                    session_start,
                    '+' || CAST(CAST(duration_seconds AS INTEGER) AS TEXT) || ' seconds'
                 )
            ELSE session_end
        END                                 AS session_end,
        device_type,
        country_code,
        completed,
        skip_count,
        -- Flag for audit trail
        CASE
            WHEN JULIANDAY(session_end) < JULIANDAY(session_start)
            THEN 1 ELSE 0
        END                                 AS clock_skew_corrected
    FROM raw_sessions
    WHERE duration_seconds IS NOT NULL
      AND duration_seconds > 0
),

-- ── STEP 3: Compute engagement score and content tier ─────────
-- Engagement score = duration_minutes * (1 + completion_bonus)
-- Higher weight for completed sessions to reflect true engagement.
enriched AS (
    SELECT
        session_id,
        user_id,
        content_type,
        content_id,
        duration_seconds,
        ROUND(duration_seconds / 60.0, 2)  AS duration_minutes,
        session_start,
        session_end,
        device_type,
        country_code,
        completed,
        skip_count,
        clock_skew_corrected,
        -- Engagement score: penalize skips, reward completion
        ROUND(
            (duration_seconds / 60.0)
            * CASE WHEN completed = 1 THEN 1.25 ELSE 0.75 END
            * CASE WHEN skip_count = 0 THEN 1.10 ELSE 1.00 END,
            4
        )                                   AS engagement_score,
        -- Content tier for business segmentation
        CASE content_type
            WHEN 'music'       THEN 'entertainment'
            WHEN 'radio'       THEN 'entertainment'
            WHEN 'podcast'     THEN 'educational'
            WHEN 'audiobook'   THEN 'educational'
            ELSE                    'other'
        END                                 AS content_tier
    FROM clock_fixed
),

-- ── STEP 4: Window functions — user-level aggregations ───────
-- SUM() OVER (PARTITION BY) computes running totals per user.
-- RANK() OVER (PARTITION BY) ranks sessions by duration within each user.
-- LAG() shows the previous session's duration for trend analysis.
windowed AS (
    SELECT
        *,
        SUM(duration_seconds) OVER (
            PARTITION BY user_id
            ORDER BY session_start
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        )                                   AS user_total_seconds,

        RANK() OVER (
            PARTITION BY user_id
            ORDER BY duration_seconds DESC
        )                                   AS user_session_rank,

        LAG(duration_seconds, 1, 0) OVER (
            PARTITION BY user_id
            ORDER BY session_start
        )                                   AS prev_session_seconds
    FROM enriched
)

-- ── FINAL SELECT ──────────────────────────────────────────────
SELECT
    session_id,
    user_id,
    content_type,
    content_id,
    duration_seconds,
    duration_minutes,
    session_start,
    session_end,
    device_type,
    country_code,
    completed,
    skip_count,
    engagement_score,
    content_tier,
    user_total_seconds,
    user_session_rank,
    prev_session_seconds,
    clock_skew_corrected
FROM windowed
ORDER BY user_id ASC, session_start ASC;

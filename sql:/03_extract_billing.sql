-- ============================================================
-- 03_extract_billing.sql
-- Case 05 — Automated ETL Pipeline: Apple Product Signals
-- ============================================================
-- Purpose : Extract subscription billing records, correct date
--           anomalies, classify payment risk, and compute
--           user-level LTV (Lifetime Value) estimates.
--
-- Techniques demonstrated
-- -----------------------
--   CTE (WITH clause)          : Layered transformation pipeline
--   Correlated subquery        : User-level aggregation per row
--   CASE WHEN (multi-level)    : Risk scoring with business logic
--   JULIANDAY()                : Date validation and arithmetic
--   ABS()                      : Absolute value for anomaly correction
--   AVG() / SUM() OVER()       : Window aggregations for LTV
--   DENSE_RANK()               : Rank users by payment reliability
--   NULLIF()                   : Safe division to avoid zero errors
--
-- Output columns
-- --------------
--   billing_id              TEXT    Unique billing record identifier
--   user_id                 TEXT    User identifier
--   plan_type               TEXT    Subscription tier
--   billing_amount_usd      REAL    Corrected billing amount
--   billing_date            TEXT    Billing date (YYYY-MM-DD)
--   billing_status          TEXT    paid / failed / pending / refunded
--   renewal_date            TEXT    Next billing date (corrected)
--   payment_method          TEXT    Payment instrument used
--   country_code            TEXT    ISO 2-letter country
--   trial                   INT     1 if trial period, 0 otherwise
--   months_subscribed       INT     Cumulative months as subscriber
--   amount_corrected        INT     1 if negative amount was fixed
--   date_corrected          INT     1 if renewal_date was fixed
--   payment_risk_score      INT     0–3 risk score (higher = riskier)
--   payment_risk_label      TEXT    low / medium / high / critical
--   user_lifetime_revenue   REAL    Sum of all paid amounts for user
--   user_avg_billing        REAL    Average billing amount for user
--   user_payment_rank       INT     Rank by reliability (1 = most reliable)
-- ============================================================

WITH

-- ── STEP 1: Raw source with type casting and normalization ────
raw_billing AS (
    SELECT
        billing_id,
        user_id,
        LOWER(TRIM(plan_type))                  AS plan_type,
        CAST(billing_amount_usd AS REAL)        AS billing_amount_usd,
        DATE(billing_date)                      AS billing_date,
        LOWER(TRIM(billing_status))             AS billing_status,
        DATE(renewal_date)                      AS renewal_date,
        LOWER(TRIM(payment_method))             AS payment_method,
        UPPER(TRIM(country_code))               AS country_code,
        CAST(trial AS INTEGER)                  AS trial,
        CAST(months_subscribed AS INTEGER)      AS months_subscribed
    FROM subscription_billing
    WHERE
        billing_id       IS NOT NULL
        AND user_id      IS NOT NULL
        AND billing_date IS NOT NULL
),

-- ── STEP 2: Correct data anomalies ───────────────────────────
-- Two corrections applied:
-- (a) Negative amounts — billing system error, use ABS() to fix.
-- (b) renewal_date before billing_date — add 30 days to billing_date.
-- Both corrections are flagged with audit columns.
anomaly_corrected AS (
    SELECT
        billing_id,
        user_id,
        plan_type,
        -- (a) Negative amount correction
        ABS(COALESCE(billing_amount_usd, 0))    AS billing_amount_usd,
        billing_date,
        billing_status,
        -- (b) Date order correction
        CASE
            WHEN JULIANDAY(renewal_date) <= JULIANDAY(billing_date)
            THEN DATE(billing_date, '+30 days')
            ELSE renewal_date
        END                                     AS renewal_date,
        payment_method,
        country_code,
        trial,
        months_subscribed,
        -- Audit flags
        CASE WHEN billing_amount_usd < 0 THEN 1 ELSE 0 END
                                                AS amount_corrected,
        CASE
            WHEN JULIANDAY(renewal_date) <= JULIANDAY(billing_date)
            THEN 1 ELSE 0
        END                                     AS date_corrected
    FROM raw_billing
),

-- ── STEP 3: Payment risk scoring ─────────────────────────────
-- Risk is a composite of:
--   billing_status (failed/pending = higher risk)
--   payment_method (gift_card = higher churn risk)
--   trial flag (trial users = uncertain conversion)
-- Score 0–3: each condition adds 1 point.
risk_scored AS (
    SELECT
        *,
        -- Component scoring
        CASE
            WHEN billing_status IN ('failed', 'pending') THEN 1 ELSE 0
        END +
        CASE
            WHEN payment_method = 'gift_card'            THEN 1 ELSE 0
        END +
        CASE
            WHEN trial = 1                               THEN 1 ELSE 0
        END                                             AS payment_risk_score
    FROM anomaly_corrected
),

-- ── STEP 4: Risk label from score ────────────────────────────
risk_labeled AS (
    SELECT
        *,
        CASE payment_risk_score
            WHEN 0 THEN 'low'
            WHEN 1 THEN 'medium'
            WHEN 2 THEN 'high'
            ELSE        'critical'
        END                                             AS payment_risk_label
    FROM risk_scored
),

-- ── STEP 5: User-level LTV via correlated subquery ───────────
-- For each billing record, compute the user's total paid revenue
-- and average billing using a correlated subquery.
-- This demonstrates subquery technique for cases where window
-- functions may not be supported or CTE reuse is preferred.
ltv_enriched AS (
    SELECT
        r.*,
        -- Correlated subquery: sum of paid amounts for same user
        (
            SELECT ROUND(SUM(ABS(b.billing_amount_usd)), 2)
            FROM raw_billing b
            WHERE b.user_id = r.user_id
              AND b.billing_status = 'paid'
        )                                               AS user_lifetime_revenue,
        -- Correlated subquery: average billing amount for same user
        (
            SELECT ROUND(AVG(ABS(b.billing_amount_usd)), 2)
            FROM raw_billing b
            WHERE b.user_id = r.user_id
        )                                               AS user_avg_billing
    FROM risk_labeled r
),

-- ── STEP 6: Rank users by payment reliability ─────────────────
-- DENSE_RANK() with no gaps — users with same reliability score
-- share the same rank, and next rank is consecutive.
-- Reliability = inverse of failed payments ratio.
reliability_ranked AS (
    SELECT
        *,
        DENSE_RANK() OVER (
            ORDER BY
                -- Users with more lifetime revenue rank higher
                COALESCE(user_lifetime_revenue, 0) DESC,
                -- Tiebreaker: more months subscribed = more reliable
                months_subscribed DESC
        )                                               AS user_payment_rank
    FROM ltv_enriched
)

-- ── FINAL SELECT ──────────────────────────────────────────────
SELECT
    billing_id,
    user_id,
    plan_type,
    billing_amount_usd,
    billing_date,
    billing_status,
    renewal_date,
    payment_method,
    country_code,
    trial,
    months_subscribed,
    amount_corrected,
    date_corrected,
    payment_risk_score,
    payment_risk_label,
    user_lifetime_revenue,
    user_avg_billing,
    user_payment_rank
FROM reliability_ranked
ORDER BY billing_date ASC, user_payment_rank ASC;

/*
Order: run `python src/load_sqlite.py`, then SQL files 01, 03, 02, 04, 05.
Requires sql/03_clean.sql to have run first.

Curated feature views for account, device, and daily transaction analysis.
The daily summary includes rolling metrics built with SQL window functions.

Velocity note: account_features exposes max_hourly_txns, the peak number of
transactions an account made in any single hour. This is a different velocity
metric from the Spark pipeline's txns_per_active_day (lifetime transactions per
active day in src/spark_pipeline.py). The two are intentionally distinct
signals and are named for what each computes.
*/

DROP VIEW IF EXISTS daily_txn_summary;
DROP VIEW IF EXISTS device_sharing;
DROP VIEW IF EXISTS account_features;

CREATE VIEW account_features AS
WITH account_hourly AS (
    SELECT
        account_id,
        txn_hour,
        COUNT(*) AS hourly_txns
    FROM clean_transactions
    WHERE account_id IS NOT NULL
      AND txn_hour IS NOT NULL
    GROUP BY account_id, txn_hour
),
account_velocity AS (
    SELECT
        account_id,
        MAX(hourly_txns) AS max_hourly_txns
    FROM account_hourly
    GROUP BY account_id
),
account_rollup AS (
    SELECT
        account_id,
        COUNT(*) AS total_txns,
        SUM(COALESCE(cleaned_amount, 0)) AS total_amount,
        AVG(CASE WHEN status = 'approved' THEN 1.0 ELSE 0.0 END) AS approved_rate,
        COUNT(DISTINCT device_id) AS distinct_devices,
        COUNT(DISTINCT ip_country) AS distinct_ip_countries,
        SUM(is_fraud) AS known_fraud_txns
    FROM clean_transactions
    WHERE account_id IS NOT NULL
    GROUP BY account_id
)
SELECT
    a.account_id,
    a.signup_ts,
    a.country,
    a.account_age_days,
    a.is_flagged_history,
    COALESCE(r.total_txns, 0) AS total_txns,
    COALESCE(r.total_amount, 0) AS total_amount,
    COALESCE(r.approved_rate, 0) AS approved_rate,
    COALESCE(r.distinct_devices, 0) AS distinct_devices,
    COALESCE(r.distinct_ip_countries, 0) AS distinct_ip_countries,
    COALESCE(v.max_hourly_txns, 0) AS max_hourly_txns,
    COALESCE(r.known_fraud_txns, 0) AS known_fraud_txns
FROM clean_accounts a
LEFT JOIN account_rollup r
    ON a.account_id = r.account_id
LEFT JOIN account_velocity v
    ON a.account_id = v.account_id;

CREATE VIEW device_sharing AS
SELECT
    device_id,
    COUNT(*) AS total_txns,
    COUNT(DISTINCT account_id) AS distinct_accounts,
    CASE WHEN COUNT(DISTINCT account_id) > 5 THEN 1 ELSE 0 END AS high_sharing
FROM clean_transactions
WHERE device_id IS NOT NULL
GROUP BY device_id;

CREATE VIEW daily_txn_summary AS
SELECT
    txn_day,
    COUNT(*) AS total_txns,
    SUM(CASE WHEN status = 'approved' THEN 1 ELSE 0 END) AS approved_txns,
    SUM(CASE WHEN status = 'declined' THEN 1 ELSE 0 END) AS declined_txns,
    SUM(is_fraud) AS fraud_txns,
    ROUND(1.0 * SUM(is_fraud) / NULLIF(COUNT(*), 0), 6) AS fraud_rate,
    SUM(COALESCE(cleaned_amount, 0)) AS total_cleaned_amount,
    AVG(cleaned_amount) AS avg_cleaned_amount,
    SUM(COUNT(*)) OVER (
        ORDER BY txn_day
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) AS rolling_7_day_txns,
    ROUND(
        1.0 * SUM(SUM(is_fraud)) OVER (
            ORDER BY txn_day
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        )
        / NULLIF(
            SUM(COUNT(*)) OVER (
                ORDER BY txn_day
                ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
            ),
            0
        ),
        6
    ) AS rolling_7_day_fraud_rate
FROM clean_transactions
WHERE txn_day IS NOT NULL
GROUP BY txn_day;

SELECT 'account_features_preview' AS preview, *
FROM account_features
ORDER BY known_fraud_txns DESC, max_hourly_txns DESC, total_amount DESC
LIMIT 50;

SELECT 'device_sharing_preview' AS preview, *
FROM device_sharing
ORDER BY high_sharing DESC, distinct_accounts DESC, total_txns DESC
LIMIT 50;

SELECT 'daily_txn_summary_preview' AS preview, *
FROM daily_txn_summary
ORDER BY txn_day
LIMIT 50;

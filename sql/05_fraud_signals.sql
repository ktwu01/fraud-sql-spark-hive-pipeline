/*
Order: run `python src/load_sqlite.py`, then SQL files 01, 03, 02, 04, 05.
Requires sql/03_clean.sql and sql/04_features.sql to have run first.

Detection queries for planted educational fraud patterns.

Interval syntax notes for the payment-fraud query:
  SQLite: datetime(t.txn_ts, '-30 minutes').
  PostgreSQL: CAST(t.txn_ts AS timestamp) - INTERVAL '30 minutes'.
  MySQL: DATE_SUB(CAST(t.txn_ts AS DATETIME), INTERVAL 30 MINUTE).
  SQL Server: DATEADD(minute, -30, TRY_CONVERT(datetime2, t.txn_ts)).
*/

SELECT 'account_takeover_candidates' AS signal,
       af.account_id,
       af.country,
       af.total_txns,
       af.max_hourly_txns,
       af.distinct_devices,
       af.distinct_ip_countries,
       af.total_amount,
       af.known_fraud_txns,
       COUNT(CASE WHEN ct.ip_country <> af.country THEN 1 END) AS foreign_ip_txns,
       MAX(ct.cleaned_amount) AS max_cleaned_amount
FROM account_features af
JOIN clean_transactions ct
    ON af.account_id = ct.account_id
GROUP BY
    af.account_id,
    af.country,
    af.total_txns,
    af.max_hourly_txns,
    af.distinct_devices,
    af.distinct_ip_countries,
    af.total_amount,
    af.known_fraud_txns
HAVING af.max_hourly_txns >= 5
   AND (af.distinct_devices >= 2 OR af.distinct_ip_countries >= 2)
ORDER BY
    foreign_ip_txns DESC,
    af.max_hourly_txns DESC,
    af.distinct_ip_countries DESC,
    af.total_amount DESC
LIMIT 50;

WITH account_amounts AS (
    SELECT
        account_id,
        AVG(cleaned_amount) AS avg_account_amount
    FROM clean_transactions
    WHERE cleaned_amount IS NOT NULL
    GROUP BY account_id
),
approved_after_declines AS (
    SELECT
        t.txn_id,
        t.account_id,
        t.device_id,
        t.txn_ts,
        t.cleaned_amount,
        t.merchant_category,
        t.ip_country,
        a.avg_account_amount,
        (
            SELECT COUNT(*)
            FROM clean_transactions d
            WHERE d.account_id = t.account_id
              AND d.device_id = t.device_id
              AND d.merchant_category = t.merchant_category
              AND d.status = 'declined'
              AND datetime(d.txn_ts) BETWEEN datetime(t.txn_ts, '-30 minutes') AND datetime(t.txn_ts)
        ) AS declined_before_approval
    FROM clean_transactions t
    LEFT JOIN account_amounts a
        ON t.account_id = a.account_id
    WHERE t.status = 'approved'
      AND t.cleaned_amount IS NOT NULL
)
SELECT 'payment_fraud_candidates' AS signal,
       txn_id,
       account_id,
       device_id,
       txn_ts,
       merchant_category,
       cleaned_amount,
       ROUND(avg_account_amount, 2) AS avg_account_amount,
       declined_before_approval,
       ip_country
FROM approved_after_declines
WHERE declined_before_approval >= 2
  AND (
      cleaned_amount >= 500
      OR cleaned_amount >= 3.0 * COALESCE(avg_account_amount, cleaned_amount)
  )
ORDER BY declined_before_approval DESC, cleaned_amount DESC
LIMIT 50;

SELECT 'collusion_ring_candidates' AS signal,
       ds.device_id,
       ds.distinct_accounts,
       ds.total_txns AS device_total_txns,
       COUNT(DISTINCT ct.account_id) AS active_accounts_on_device,
       COUNT(DISTINCT ct.counterparty_account_id) AS distinct_counterparties,
       SUM(CASE WHEN ct.merchant_category = 'money_transfer' THEN 1 ELSE 0 END) AS money_transfer_txns,
       SUM(CASE WHEN ct.merchant_category = 'marketplace' THEN 1 ELSE 0 END) AS marketplace_txns,
       SUM(ct.is_fraud) AS known_fraud_txns,
       MIN(ct.txn_ts) AS first_seen_ts,
       MAX(ct.txn_ts) AS last_seen_ts
FROM device_sharing ds
JOIN clean_transactions ct
    ON ds.device_id = ct.device_id
WHERE ds.high_sharing = 1
GROUP BY ds.device_id, ds.distinct_accounts, ds.total_txns
HAVING active_accounts_on_device > 5
ORDER BY
    distinct_counterparties DESC,
    active_accounts_on_device DESC,
    money_transfer_txns DESC,
    marketplace_txns DESC
LIMIT 50;

SELECT 'ranked_suspect_accounts' AS signal,
       af.account_id,
       af.country,
       af.total_txns,
       af.total_amount,
       af.approved_rate,
       af.distinct_devices,
       af.distinct_ip_countries,
       af.max_hourly_txns,
       COUNT(CASE WHEN ds.high_sharing = 1 THEN 1 END) AS txns_on_high_sharing_devices,
       SUM(ct.is_fraud) AS known_fraud_txns,
       -- NOTE: this score intentionally includes the synthetic is_fraud
       -- ground-truth label (the SUM(ct.is_fraud) * 5 term) to demonstrate how
       -- a labeled signal would rank accounts. This is a teaching artifact, not
       -- a deployable detector: a production scorer would not have the label at
       -- scoring time. The behavioral terms above (velocity, device and IP
       -- spread, shared-device exposure) are the label-free signals.
       (
           af.max_hourly_txns * 3
           + af.distinct_devices
           + af.distinct_ip_countries
           + COUNT(CASE WHEN ds.high_sharing = 1 THEN 1 END)
           + SUM(ct.is_fraud) * 5
       ) AS suspect_score
FROM account_features af
JOIN clean_transactions ct
    ON af.account_id = ct.account_id
LEFT JOIN device_sharing ds
    ON ct.device_id = ds.device_id
GROUP BY
    af.account_id,
    af.country,
    af.total_txns,
    af.total_amount,
    af.approved_rate,
    af.distinct_devices,
    af.distinct_ip_countries,
    af.max_hourly_txns
ORDER BY suspect_score DESC, af.total_amount DESC
LIMIT 50;

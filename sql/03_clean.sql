/*
Order: run `python src/load_sqlite.py`, then SQL files 01, 03, 02, 04, 05.

Creates clean views over raw tables. SQLite 3.25 and newer supports the
ROW_NUMBER window function used for deduplication.

Date function notes:
  SQLite day bucket: strftime('%Y-%m-%d', txn_ts).
  PostgreSQL day bucket: date_trunc('day', txn_ts).
  MySQL day bucket: DATE_FORMAT(txn_ts, '%Y-%m-%d').
  SQL Server day bucket: CAST(txn_ts AS date).
  SQLite datetime(txn_ts) parses ISO text. PostgreSQL and MySQL can CAST text
  to TIMESTAMP or DATETIME. SQL Server can use TRY_CONVERT(datetime2, txn_ts).
*/

DROP VIEW IF EXISTS clean_transactions;
DROP VIEW IF EXISTS clean_accounts;

CREATE VIEW clean_accounts AS
WITH ranked_accounts AS (
    SELECT
        account_id,
        signup_ts,
        country,
        account_age_days,
        is_flagged_history,
        synthetic_data_note,
        ROW_NUMBER() OVER (
            PARTITION BY account_id
            ORDER BY signup_ts DESC, account_age_days ASC
        ) AS rn
    FROM accounts
    WHERE account_id IS NOT NULL
      AND TRIM(account_id) <> ''
)
SELECT
    account_id,
    signup_ts,
    CASE
        WHEN country IS NULL OR TRIM(country) = '' THEN 'UNKNOWN'
        ELSE UPPER(TRIM(country))
    END AS country,
    account_age_days,
    CASE
        WHEN is_flagged_history IN (1, '1', 'true', 'TRUE', 'True') THEN 1
        ELSE 0
    END AS is_flagged_history,
    synthetic_data_note
FROM ranked_accounts
WHERE rn = 1;

CREATE VIEW clean_transactions AS
WITH ranked_transactions AS (
    SELECT
        txn_id,
        account_id,
        device_id,
        txn_ts,
        amount,
        currency,
        merchant_category,
        status,
        ip_country,
        counterparty_account_id,
        is_fraud,
        fraud_type,
        synthetic_data_note,
        ROW_NUMBER() OVER (
            PARTITION BY txn_id
            ORDER BY txn_ts DESC, account_id, device_id
        ) AS rn
    FROM transactions
    WHERE txn_id IS NOT NULL
      AND TRIM(txn_id) <> ''
      AND (txn_ts IS NULL OR datetime(txn_ts) < datetime('2030-01-01 00:00:00'))
)
SELECT
    txn_id,
    account_id,
    device_id,
    txn_ts,
    strftime('%Y-%m-%d', txn_ts) AS txn_day,
    strftime('%Y-%m-%d %H:00:00', txn_ts) AS txn_hour,
    amount AS raw_amount,
    CASE
        WHEN amount IS NULL THEN NULL
        WHEN amount < 0 THEN NULL
        WHEN amount > 50000 THEN NULL
        ELSE amount
    END AS cleaned_amount,
    CASE
        WHEN currency IS NULL OR TRIM(currency) = '' THEN 'UNKNOWN'
        ELSE UPPER(TRIM(currency))
    END AS currency,
    LOWER(TRIM(merchant_category)) AS merchant_category,
    LOWER(TRIM(status)) AS status,
    CASE
        WHEN ip_country IS NULL OR TRIM(ip_country) = '' THEN 'UNKNOWN'
        ELSE UPPER(TRIM(ip_country))
    END AS ip_country,
    counterparty_account_id,
    CASE
        WHEN is_fraud IN (1, '1', 'true', 'TRUE', 'True') THEN 1
        ELSE 0
    END AS is_fraud,
    COALESCE(NULLIF(LOWER(TRIM(fraud_type)), ''), 'none') AS fraud_type,
    synthetic_data_note
FROM ranked_transactions
WHERE rn = 1;

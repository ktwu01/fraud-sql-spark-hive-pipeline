/*
Order: run `python src/load_sqlite.py`, then SQL files 01, 03, 02, 04, 05.

Raw data profiling. This file is SQLite-runnable and keeps the SQL portable
where practical. It intentionally profiles messy raw tables rather than the
clean views.
*/

SELECT 'row_counts' AS section, 'accounts' AS table_name, COUNT(*) AS row_count
FROM accounts
UNION ALL
SELECT 'row_counts', 'devices', COUNT(*)
FROM devices
UNION ALL
SELECT 'row_counts', 'transactions', COUNT(*)
FROM transactions;

SELECT 'key_nulls' AS section, 'accounts' AS table_name, 'account_id' AS column_name,
       SUM(CASE WHEN account_id IS NULL OR TRIM(account_id) = '' THEN 1 ELSE 0 END) AS null_count
FROM accounts
UNION ALL
SELECT 'key_nulls', 'devices', 'device_id',
       SUM(CASE WHEN device_id IS NULL OR TRIM(device_id) = '' THEN 1 ELSE 0 END)
FROM devices
UNION ALL
SELECT 'key_nulls', 'transactions', 'txn_id',
       SUM(CASE WHEN txn_id IS NULL OR TRIM(txn_id) = '' THEN 1 ELSE 0 END)
FROM transactions
UNION ALL
SELECT 'key_nulls', 'transactions', 'account_id',
       SUM(CASE WHEN account_id IS NULL OR TRIM(account_id) = '' THEN 1 ELSE 0 END)
FROM transactions
UNION ALL
SELECT 'key_nulls', 'transactions', 'device_id',
       SUM(CASE WHEN device_id IS NULL OR TRIM(device_id) = '' THEN 1 ELSE 0 END)
FROM transactions;

SELECT 'duplicate_accounts' AS section, account_id, COUNT(*) AS duplicate_count
FROM accounts
GROUP BY account_id
HAVING COUNT(*) > 1
ORDER BY duplicate_count DESC, account_id
LIMIT 50;

SELECT 'duplicate_devices' AS section, device_id, COUNT(*) AS duplicate_count
FROM devices
GROUP BY device_id
HAVING COUNT(*) > 1
ORDER BY duplicate_count DESC, device_id
LIMIT 50;

SELECT 'duplicate_transactions' AS section, txn_id, COUNT(*) AS duplicate_count
FROM transactions
GROUP BY txn_id
HAVING COUNT(*) > 1
ORDER BY duplicate_count DESC, txn_id
LIMIT 50;

SELECT 'amount_profile' AS section,
       COUNT(*) AS row_count,
       SUM(CASE WHEN amount IS NULL THEN 1 ELSE 0 END) AS null_amounts,
       SUM(CASE WHEN amount < 0 THEN 1 ELSE 0 END) AS negative_amounts,
       SUM(CASE WHEN amount > 50000 THEN 1 ELSE 0 END) AS outlier_amounts,
       MIN(amount) AS min_amount,
       MAX(amount) AS max_amount,
       AVG(amount) AS avg_amount
FROM transactions;

SELECT 'raw_account_country_values' AS section,
       COALESCE(country, '<NULL>') AS raw_country,
       COUNT(*) AS row_count
FROM accounts
GROUP BY country
ORDER BY row_count DESC, raw_country
LIMIT 50;

SELECT 'raw_transaction_currency_values' AS section,
       COALESCE(currency, '<NULL>') AS raw_currency,
       COUNT(*) AS row_count
FROM transactions
GROUP BY currency
ORDER BY row_count DESC, raw_currency
LIMIT 50;

SELECT 'fraud_prevalence' AS section,
       COUNT(*) AS total_transactions,
       SUM(CASE WHEN is_fraud IN (1, '1', 'true', 'TRUE', 'True') THEN 1 ELSE 0 END) AS fraud_transactions,
       ROUND(
           1.0 * SUM(CASE WHEN is_fraud IN (1, '1', 'true', 'TRUE', 'True') THEN 1 ELSE 0 END)
           / NULLIF(COUNT(*), 0),
           6
       ) AS fraud_rate
FROM transactions;

SELECT 'fraud_type_counts' AS section,
       COALESCE(fraud_type, '<NULL>') AS fraud_type,
       COUNT(*) AS row_count
FROM transactions
GROUP BY fraud_type
ORDER BY row_count DESC, fraud_type;

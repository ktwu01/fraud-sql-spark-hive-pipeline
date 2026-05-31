/*
Order: run `python src/load_sqlite.py`, then run SQL files 01, 03, 02, 04, 05.

This schema is rerunnable in SQLite and documents the logical RDBMS layout.
The loader creates the same raw tables before loading data. These statements are
included so the schema can also be inspected or created directly.

Type notes:
  SQLite: TEXT, INTEGER, REAL.
  PostgreSQL: VARCHAR or TEXT, TIMESTAMP, BOOLEAN, NUMERIC.
  MySQL: VARCHAR or TEXT, DATETIME, BOOLEAN or TINYINT(1), DECIMAL.
  SQL Server: VARCHAR or NVARCHAR, DATETIME2, BIT, DECIMAL.

Key notes:
  accounts.account_id is a natural primary-key candidate after deduplication,
  but the raw table intentionally allows duplicates.
  devices.device_id is a natural primary-key candidate.
  transactions.txn_id is a transaction primary-key candidate.
  transactions.account_id and transactions.device_id are foreign-key candidates
  to accounts and devices after raw data quality checks.
*/

CREATE TABLE IF NOT EXISTS accounts (
    account_id TEXT,
    signup_ts TEXT,
    country TEXT,
    account_age_days INTEGER,
    is_flagged_history INTEGER,
    synthetic_data_note TEXT
);

CREATE TABLE IF NOT EXISTS devices (
    device_id TEXT,
    device_type TEXT,
    os_version TEXT,
    synthetic_data_note TEXT
);

CREATE TABLE IF NOT EXISTS transactions (
    txn_id TEXT,
    account_id TEXT,
    device_id TEXT,
    txn_ts TEXT,
    amount REAL,
    currency TEXT,
    merchant_category TEXT,
    status TEXT,
    ip_country TEXT,
    counterparty_account_id TEXT,
    is_fraud INTEGER,
    fraud_type TEXT,
    synthetic_data_note TEXT
);

/*
Index notes:
  SQLite, PostgreSQL, MySQL, and SQL Server all support B-tree indexes for these
  lookup and grouping paths. PostgreSQL can also use partial indexes, MySQL may
  require index length limits for long text columns, and SQL Server often uses
  included columns for covering indexes.
*/
CREATE INDEX IF NOT EXISTS idx_accounts_account_id
    ON accounts (account_id);

CREATE INDEX IF NOT EXISTS idx_devices_device_id
    ON devices (device_id);

CREATE INDEX IF NOT EXISTS idx_transactions_txn_id
    ON transactions (txn_id);

CREATE INDEX IF NOT EXISTS idx_transactions_account_id
    ON transactions (account_id);

CREATE INDEX IF NOT EXISTS idx_transactions_device_id
    ON transactions (device_id);

CREATE INDEX IF NOT EXISTS idx_transactions_txn_ts
    ON transactions (txn_ts);

CREATE INDEX IF NOT EXISTS idx_transactions_fraud_type
    ON transactions (fraud_type);

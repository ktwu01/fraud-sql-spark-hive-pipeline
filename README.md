# fraud-sql-spark-hive-pipeline

PORTFOLIO / EDUCATIONAL project on SYNTHETIC data only, NOT production, NOT real data.

## JD line covered

> "Using SQL and Spark to query, explore, and manipulate data from Apache Hive and relational database management systems including MySQL, Microsoft SQL Server, or PostgreSQL"

> "Mining, preparing, cleansing, and analyzing structured data using SQL/Python"

## Overview

This demo is a deterministic synthetic fraud analytics pipeline. The generator creates raw account, device, and transaction tables with planted account_takeover, payment_fraud, and collusion_ring labels. The clean-room run used seed=42 and produced 5075 raw account rows, 3000 raw device rows, and 50000 raw transaction rows.

Raw Parquet under `data/parquet/` stands in for the Apache Hive warehouse layer. PySpark reads those Parquet directories as Spark temp views, runs Spark SQL for joins, aggregates, cleaning, window-function dedupe, and velocity features, then writes curated Parquet feature tables under `data/parquet/curated/`.

SQLite stands in for the local RDBMS. It intentionally loads the raw messy data, 5075 account rows, 3000 device rows, and 50000 transaction rows, so the ANSI-style SQL views perform the same mining and cleansing work locally.

### Scope and honest limitations

This is a local, single-machine demo, not a production deployment:

- There is no real Hive metastore. The Parquet directories are read directly into Spark temp views, which exercises the Spark SQL query and feature-engineering work without a metastore or external table DDL.
- The RDBMS layer is SQLite only. There is no live MySQL, PostgreSQL, or SQL Server, and no JDBC connection. The SQL is written in an ANSI-leaning style with per-dialect notes in the SQL file comments, but the executable path uses SQLite functions (`strftime`, `datetime`), so the SQL is not drop-in portable without the documented dialect edits.
- Spark reads Parquet, not the RDBMS. Spark and the SQLite SQL run as two parallel implementations of the same cleansing and feature logic over the same synthetic data; the pipeline does not have Spark query SQLite over JDBC.
- The fraud-signal queries are illustrative. The `ranked_suspect_accounts` score in `sql/05_fraud_signals.sql` intentionally includes the synthetic `is_fraud` ground-truth label to show how a labeled signal would rank accounts; a deployable detector would not have access to that label at scoring time.

## Architecture

1. `src/generate_data.py` creates deterministic synthetic data with planted fraud patterns.
2. Raw account, device, and transaction data is written as Parquet, representing the Apache Hive warehouse layer.
3. `src/spark_pipeline.py` uses PySpark Spark SQL on `local[2]` to clean and curate features.
4. Spark cleaning keeps 5000 account rows after removing 75 duplicate rows with `ROW_NUMBER`, coalesces null or empty country values to `UNKNOWN`, and normalizes country and currency with `TRIM` and `UPPER`.
5. Spark cleaning keeps 49988 transaction rows after removing 12 far-future-timestamp rows. Amount cleansing writes `cleaned_amount`, nulling out negatives, nulls, and outliers above 50000. The same 50000 outlier threshold is used by the RDBMS cleansing in `sql/03_clean.sql`, so the Spark and SQL `cleaned_amount` columns agree row for row.
6. `src/load_sqlite.py` loads the raw messy data into `data/sqlite/fraud.db`.
7. `sql/*.sql` demonstrates ANSI SQL profiling, cleaning, feature building, and fraud signal queries against the RDBMS layer.

## How to run

Primary end-to-end run:

```bash
export PYTHON=../.venv-shared/bin/python
export JAVA_HOME=$(/usr/libexec/java_home -v 17)  # pyspark 4.1.2 needs Java 17+
./run.sh
```

Run each step individually:

```bash
export PYTHON=../.venv-shared/bin/python
export JAVA_HOME=$(/usr/libexec/java_home -v 17)  # pyspark 4.1.2 needs Java 17+

$PYTHON src/generate_data.py
$PYTHON src/spark_pipeline.py
$PYTHON src/load_sqlite.py

sqlite3 data/sqlite/fraud.db < sql/01_schema.sql
sqlite3 data/sqlite/fraud.db < sql/02_profile.sql > outputs/sql_02_profile.txt
cat sql/03_clean.sql sql/04_features.sql | sqlite3 data/sqlite/fraud.db > outputs/sql_04_features.txt
cat sql/03_clean.sql sql/04_features.sql sql/05_fraud_signals.sql | sqlite3 data/sqlite/fraud.db > outputs/sql_05_fraud_signals.txt
```

The clean and feature SQL files create regular views, which do persist in the database file across connections. The individual run snippets above concatenate the dependent files into one invocation only so a fresh checkout produces every output in a single pass; if you have already run files 03 and 04 once against the database, files 04 and 05 can also be run on their own in a later connection.

PySpark needs Java. pyspark 4.1.2 requires Java 17 or newer; the verified run used Java 17 (Homebrew openjdk@17), Spark master `local[2]`, `pyspark` 4.1.2, `pyarrow` for Parquet IO, and the `sqlite3` CLI.

## Repo layout

```text
fraud-sql-spark-hive-pipeline/
  README.md
  RESULTS.md
  LICENSE
  requirements.txt
  run.sh                         End-to-end local pipeline runner.
  src/
    generate_data.py             Creates deterministic synthetic raw data and samples.
    spark_pipeline.py            Runs Spark SQL cleaning and curated feature writes.
    load_sqlite.py               Loads raw messy data into SQLite.
  sql/
    01_schema.sql                RDBMS table schema and type notes.
    02_profile.sql               Raw data profiling queries.
    03_clean.sql                 Clean account and transaction views.
    04_features.sql              Account, device, and daily feature views.
    05_fraud_signals.sql         Fraud signal queries for planted patterns.
  data/
    sample/
      accounts_sample.csv        Committed synthetic account sample.
      devices_sample.csv         Committed synthetic device sample.
      transactions_sample.csv    Committed synthetic transaction sample.
    parquet/                     Gitignored runtime Parquet warehouse.
    sqlite/                      Gitignored runtime SQLite database.
  outputs/
    account_features_preview.csv Top 50 accounts by total_amount.
    device_sharing_top.csv       Top 50 devices by distinct_accounts.
    daily_txn_summary.csv        All 372 daily summary rows.
    profiling_summary.txt        Spark profiling summary.
    sql_02_profile.txt           SQL profiling output.
    sql_04_features.txt          SQL feature output.
    sql_05_fraud_signals.txt     SQL fraud signal output.
```

## Sample output

The verified clean-room run produced these headline results:

| Area | Result |
| --- | --- |
| Raw Parquet warehouse | accounts 5075 rows, devices 3000 rows, transactions 50000 rows |
| Spark clean accounts | 5000 rows, with 75 duplicate rows removed by `ROW_NUMBER` dedupe |
| Spark clean transactions | 49988 rows, with 12 far-future-timestamp rows removed |
| Fraud labels | 2955 fraud rows, 5.91 percent prevalence |
| Fraud type counts | account_takeover 960, collusion_ring 800, payment_fraud 1195, none 47045 |
| Curated feature tables | account_features 4999 rows, device_sharing 3000 rows, daily_txn_summary 372 rows |
| SQLite raw load | accounts 5075 rows, devices 3000 rows, transactions 50000 rows |

Committed sample outputs are under `outputs/`. Committed synthetic CSV samples are under `data/sample/`.

## Portability

The ANSI SQL runs locally with `sqlite3`. The same SQL is structured to run on PostgreSQL, MySQL, and Microsoft SQL Server with the dialect notes embedded as comments in the SQL files for date buckets, timestamps, booleans, numeric types, and interval syntax.

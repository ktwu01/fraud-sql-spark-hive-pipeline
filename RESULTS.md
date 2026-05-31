# Results

PORTFOLIO / EDUCATIONAL project on SYNTHETIC data only, NOT production, NOT real data.

These results come from a deterministic clean-room end-to-end run with seed=42.

## Headline numbers

| Table | Raw rows | Cleaned rows | Rows removed | Cleansing performed |
| --- | ---: | ---: | ---: | --- |
| accounts | 5075 | 5000 | 75 duplicate rows | `ROW_NUMBER` dedupe, null or empty country coalesced to `UNKNOWN`, country normalized with `TRIM` and `UPPER` |
| devices | 3000 | 3000 | 0 | Used as generated for device sharing features |
| transactions | 50000 | 49988 | 12 far-future-timestamp rows | `cleaned_amount` nulls out negatives, nulls, and outliers above 100000 |

## Fraud labels

| Metric | Count |
| --- | ---: |
| account_takeover | 960 |
| collusion_ring | 800 |
| payment_fraud | 1195 |
| none | 47045 |
| total fraud | 2955 |
| prevalence | 5.91 percent |

## Curated feature tables

| Feature table | Rows |
| --- | ---: |
| account_features | 4999 |
| device_sharing | 3000 |
| daily_txn_summary | 372 |

## What the pipeline demonstrates

- Spark SQL on Hive-style Parquet for joins, aggregates, cleaning, window-function dedupe, and velocity features.
- ANSI SQL on the RDBMS layer for the same mining and cleansing workflow.
- SQL portability to PostgreSQL, MySQL, and Microsoft SQL Server, with dialect notes embedded in the SQL files.
- Structured data preparation and analysis using SQL and Python.

## How these numbers were produced

The numbers were produced by running `./run.sh` with the shared venv Python at `../.venv-shared/bin/python`, `pyspark` 4.1.2, `pyarrow`, a Java 17 runtime (required by pyspark 4.1.2), Spark master `local[2]`, and the `sqlite3` CLI. The run used seed=42 and is deterministic.

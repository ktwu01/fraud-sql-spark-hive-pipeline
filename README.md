# fraud-sql-spark-hive-pipeline

PORTFOLIO / EDUCATIONAL project on SYNTHETIC data only, NOT production, NOT real data.

## JD line covered

> "Using SQL and Spark to query, explore, and manipulate data from Apache Hive and relational database management systems including MySQL, Microsoft SQL Server, or PostgreSQL"

> "Mining, preparing, cleansing, and analyzing structured data using SQL/Python"

## Architecture

This section is scaffolded in step 1 and will be filled in with implementation details in later steps.

The synthetic generator will produce ~50k transactions, ~5k accounts, and ~3k devices with planted fraud patterns: account takeover, payment fraud, and collusion rings.

Raw data will be written to Parquet, acting as the Apache Hive warehouse. A cleaned copy will be loaded into a local SQLite database, acting as the RDBMS / PostgreSQL stand-in. The same ANSI SQL runs on PostgreSQL or MySQL with minor connection and type adjustments.

A PySpark job will read the Parquet Hive tables and run Spark SQL to join, aggregate, clean, and write curated feature tables. Plain `.sql` files will demonstrate the same mining and cleansing workflow on the RDBMS.

## How to run

Filled in later steps. The final workflow will use `run.sh`.

## Repo layout

Filled in later steps.

```text
fraud-sql-spark-hive-pipeline/
  README.md
  LICENSE
  requirements.txt
  run.sh
  src/
  sql/
  data/
    sample/
  outputs/
```

## Sample output

Filled in later steps.

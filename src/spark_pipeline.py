"""Clean raw Hive-style parquet tables and build curated fraud features."""

from __future__ import annotations

import argparse
import shutil
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession


FUTURE_TS_CUTOFF = "2026-06-01 00:00:00"
ABSURD_AMOUNT_CUTOFF = 50000.0
HIGH_SHARING_ACCOUNT_CUTOFF = 8


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build Spark SQL fraud features from raw Hive-style parquet tables."
    )
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--out-dir", type=Path, default=Path("outputs"))
    return parser.parse_args()


def build_spark() -> SparkSession:
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("fraud-hive-spark-pipeline")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def scalar_int(spark: SparkSession, sql_text: str) -> int:
    return int(spark.sql(sql_text).first()[0])


def write_single_csv(df: DataFrame, output_file: Path) -> None:
    tmp_dir = output_file.with_name(f".{output_file.stem}_tmp")
    if tmp_dir.exists():
        shutil.rmtree(tmp_dir)
    if output_file.exists():
        output_file.unlink()

    (
        df.coalesce(1)
        .write.mode("overwrite")
        .option("header", "true")
        .csv(str(tmp_dir))
    )
    part_files = sorted(tmp_dir.glob("part-*.csv"))
    if not part_files:
        raise RuntimeError(f"No CSV part file written for {output_file}")

    output_file.parent.mkdir(parents=True, exist_ok=True)
    shutil.move(str(part_files[0]), str(output_file))
    shutil.rmtree(tmp_dir)


def write_profiling_summary(
    output_file: Path,
    metrics: dict[str, int],
) -> None:
    lines = [
        "Fraud Spark SQL profiling summary",
        "",
        "Raw row counts:",
        f"  raw_accounts: {metrics['raw_accounts']}",
        f"  raw_devices: {metrics['raw_devices']}",
        f"  raw_transactions: {metrics['raw_transactions']}",
        "",
        "Cleaning results:",
        f"  clean_accounts: {metrics['clean_accounts']}",
        f"  clean_transactions: {metrics['clean_transactions']}",
        f"  account_duplicate_rows_removed: {metrics['account_duplicate_rows_removed']}",
        f"  account_null_or_blank_country_handled: {metrics['account_null_or_blank_country']}",
        f"  transaction_null_amounts: {metrics['transaction_null_amounts']}",
        f"  transaction_negative_amounts_nullified: {metrics['transaction_negative_amounts']}",
        f"  transaction_absurd_amounts_nullified: {metrics['transaction_absurd_amounts']}",
        f"  transaction_far_future_rows_removed: {metrics['transaction_far_future_rows_removed']}",
        "",
        "Curated row counts:",
        f"  account_features: {metrics['account_features']}",
        f"  device_sharing: {metrics['device_sharing']}",
        f"  daily_txn_summary: {metrics['daily_txn_summary']}",
        "",
        "Notes:",
        "  Raw parquet inputs are used as Apache Hive external table stand-ins.",
        "  All cleansing and feature engineering transformations run through Spark SQL.",
    ]
    output_file.parent.mkdir(parents=True, exist_ok=True)
    output_file.write_text("\n".join(lines) + "\n", encoding="utf-8")


def register_raw_tables(spark: SparkSession, data_dir: Path) -> dict[str, int]:
    parquet_dir = data_dir / "parquet"
    accounts = spark.read.parquet(str(parquet_dir / "accounts"))
    devices = spark.read.parquet(str(parquet_dir / "devices"))
    transactions = spark.read.parquet(str(parquet_dir / "transactions"))

    accounts.createOrReplaceTempView("raw_accounts")
    devices.createOrReplaceTempView("raw_devices")
    transactions.createOrReplaceTempView("raw_transactions")

    print("Registered raw_accounts, raw_devices, raw_transactions temp views.")
    print("These raw parquet tables stand in for Apache Hive external tables.")
    return {
        "raw_accounts": accounts.count(),
        "raw_devices": devices.count(),
        "raw_transactions": transactions.count(),
    }


def clean_tables(spark: SparkSession) -> dict[str, int]:
    print("Cleaning accounts with Spark SQL window dedupe.")
    spark.sql(
        """
        CREATE OR REPLACE TEMP VIEW clean_accounts AS
        WITH typed_accounts AS (
            SELECT
                CAST(account_id AS STRING) AS account_id,
                CAST(signup_ts AS TIMESTAMP) AS signup_ts,
                COALESCE(NULLIF(UPPER(TRIM(CAST(country AS STRING))), ''), 'UNKNOWN') AS country,
                CAST(account_age_days AS INT) AS account_age_days,
                CAST(is_flagged_history AS BOOLEAN) AS is_flagged_history,
                CAST(synthetic_data_note AS STRING) AS synthetic_data_note
            FROM raw_accounts
            WHERE account_id IS NOT NULL
        ),
        ranked_accounts AS (
            SELECT
                *,
                ROW_NUMBER() OVER (
                    PARTITION BY account_id
                    ORDER BY signup_ts DESC NULLS LAST, account_age_days DESC NULLS LAST
                ) AS account_row_number
            FROM typed_accounts
        )
        SELECT
            account_id,
            signup_ts,
            country,
            account_age_days,
            is_flagged_history,
            synthetic_data_note
        FROM ranked_accounts
        WHERE account_row_number = 1
        """
    )

    print("Casting devices for joins.")
    spark.sql(
        """
        CREATE OR REPLACE TEMP VIEW clean_devices AS
        SELECT
            CAST(device_id AS STRING) AS device_id,
            CAST(device_type AS STRING) AS device_type,
            CAST(os_version AS STRING) AS os_version,
            CAST(synthetic_data_note AS STRING) AS synthetic_data_note
        FROM raw_devices
        WHERE device_id IS NOT NULL
        """
    )

    print("Cleaning transactions with amount rules, timestamp cutoff, and currency normalization.")
    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW clean_transactions AS
        WITH typed_transactions AS (
            SELECT
                CAST(txn_id AS STRING) AS txn_id,
                CAST(account_id AS STRING) AS account_id,
                CAST(device_id AS STRING) AS device_id,
                CAST(txn_ts AS TIMESTAMP) AS txn_ts,
                CAST(amount AS DOUBLE) AS raw_amount,
                UPPER(TRIM(CAST(currency AS STRING))) AS currency,
                CAST(merchant_category AS STRING) AS merchant_category,
                LOWER(TRIM(CAST(status AS STRING))) AS status,
                COALESCE(NULLIF(UPPER(TRIM(CAST(ip_country AS STRING))), ''), 'UNKNOWN') AS ip_country,
                CAST(counterparty_account_id AS STRING) AS counterparty_account_id,
                CAST(is_fraud AS INT) AS is_fraud,
                CAST(fraud_type AS STRING) AS fraud_type,
                CAST(synthetic_data_note AS STRING) AS synthetic_data_note
            FROM raw_transactions
            WHERE txn_id IS NOT NULL
              AND account_id IS NOT NULL
              AND device_id IS NOT NULL
        ),
        amount_cleaned AS (
            SELECT
                *,
                CASE
                    WHEN raw_amount < 0 THEN NULL
                    WHEN raw_amount > {ABSURD_AMOUNT_CUTOFF} THEN NULL
                    ELSE raw_amount
                END AS amount,
                CASE WHEN raw_amount < 0 THEN 1 ELSE 0 END AS is_negative_amount,
                CASE WHEN raw_amount > {ABSURD_AMOUNT_CUTOFF} THEN 1 ELSE 0 END AS is_absurd_amount
            FROM typed_transactions
        )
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
            CASE WHEN amount IS NULL THEN 1 ELSE 0 END AS is_bad_amount
        FROM amount_cleaned
        WHERE txn_ts IS NOT NULL
          AND txn_ts <= TIMESTAMP '{FUTURE_TS_CUTOFF}'
        """
    )

    return {
        "clean_accounts": scalar_int(spark, "SELECT COUNT(*) FROM clean_accounts"),
        "clean_transactions": scalar_int(spark, "SELECT COUNT(*) FROM clean_transactions"),
        "account_duplicate_rows_removed": scalar_int(
            spark,
            """
            SELECT COUNT(*) - COUNT(DISTINCT account_id)
            FROM raw_accounts
            WHERE account_id IS NOT NULL
            """,
        ),
        "account_null_or_blank_country": scalar_int(
            spark,
            """
            SELECT COUNT(*)
            FROM raw_accounts
            WHERE country IS NULL OR TRIM(CAST(country AS STRING)) = ''
            """,
        ),
        "transaction_null_amounts": scalar_int(
            spark,
            "SELECT COUNT(*) FROM raw_transactions WHERE amount IS NULL",
        ),
        "transaction_negative_amounts": scalar_int(
            spark,
            "SELECT COUNT(*) FROM raw_transactions WHERE CAST(amount AS DOUBLE) < 0",
        ),
        "transaction_absurd_amounts": scalar_int(
            spark,
            f"SELECT COUNT(*) FROM raw_transactions WHERE CAST(amount AS DOUBLE) > {ABSURD_AMOUNT_CUTOFF}",
        ),
        "transaction_far_future_rows_removed": scalar_int(
            spark,
            f"""
            SELECT COUNT(*)
            FROM raw_transactions
            WHERE CAST(txn_ts AS TIMESTAMP) > TIMESTAMP '{FUTURE_TS_CUTOFF}'
            """,
        ),
    }


def build_curated_tables(spark: SparkSession) -> dict[str, int]:
    print("Building account_features with SQL joins, aggregates, and velocity windows.")
    spark.sql(
        """
        CREATE OR REPLACE TEMP VIEW account_txn_enriched AS
        SELECT
            a.account_id,
            a.signup_ts,
            a.country AS account_country,
            a.account_age_days,
            a.is_flagged_history,
            t.txn_id,
            t.device_id,
            d.device_type,
            t.txn_ts,
            t.amount,
            t.currency,
            t.status,
            t.ip_country,
            t.is_fraud,
            t.is_bad_amount,
            COUNT(t.txn_id) OVER (
                PARTITION BY a.account_id, DATE_TRUNC('hour', t.txn_ts)
            ) AS txn_count_in_hour
        FROM clean_accounts a
        LEFT JOIN clean_transactions t
            ON a.account_id = t.account_id
        LEFT JOIN clean_devices d
            ON t.device_id = d.device_id
        """
    )

    spark.sql(
        """
        CREATE OR REPLACE TEMP VIEW account_features AS
        SELECT
            account_id,
            MAX(account_country) AS account_country,
            MIN(signup_ts) AS signup_ts,
            MAX(account_age_days) AS account_age_days,
            MAX(CAST(is_flagged_history AS INT)) AS is_flagged_history,
            COUNT(txn_id) AS total_txns,
            ROUND(COALESCE(SUM(amount), 0.0), 2) AS total_amount,
            ROUND(
                COALESCE(
                    SUM(CASE WHEN status = 'approved' THEN 1 ELSE 0 END) / NULLIF(COUNT(txn_id), 0),
                    0.0
                ),
                4
            ) AS approved_rate,
            COUNT(DISTINCT device_id) AS distinct_devices,
            COUNT(DISTINCT ip_country) AS distinct_ip_countries,
            ROUND(
                COALESCE(
                    COUNT(txn_id) / NULLIF(
                        (UNIX_TIMESTAMP(MAX(txn_ts)) - UNIX_TIMESTAMP(MIN(txn_ts))) / 3600.0,
                        0.0
                    ),
                    CAST(COUNT(txn_id) AS DOUBLE)
                ),
                4
            ) AS txn_velocity_per_active_hour,
            MAX(txn_count_in_hour) AS max_hourly_velocity,
            MIN(txn_ts) AS first_txn_ts,
            MAX(txn_ts) AS last_txn_ts,
            MAX(COALESCE(is_fraud, 0)) AS label_is_fraud_account,
            SUM(COALESCE(is_bad_amount, 0)) AS bad_amount_txns
        FROM account_txn_enriched
        GROUP BY account_id
        """
    )

    print("Building device_sharing collusion features.")
    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW device_sharing AS
        SELECT
            d.device_id,
            d.device_type,
            d.os_version,
            COUNT(DISTINCT t.account_id) AS distinct_accounts,
            COUNT(t.txn_id) AS total_txns,
            ROUND(COALESCE(SUM(t.amount), 0.0), 2) AS total_amount,
            MAX(COALESCE(t.is_fraud, 0)) AS any_fraud_seen,
            CASE
                WHEN COUNT(DISTINCT t.account_id) > {HIGH_SHARING_ACCOUNT_CUTOFF} THEN 1
                ELSE 0
            END AS high_sharing
        FROM clean_devices d
        LEFT JOIN clean_transactions t
            ON d.device_id = t.device_id
        GROUP BY d.device_id, d.device_type, d.os_version
        """
    )

    print("Building daily_txn_summary grouped by transaction day.")
    spark.sql(
        """
        CREATE OR REPLACE TEMP VIEW daily_txn_summary AS
        SELECT
            TO_DATE(txn_ts) AS txn_day,
            COUNT(*) AS txn_count,
            ROUND(COALESCE(SUM(amount), 0.0), 2) AS total_amount,
            SUM(COALESCE(is_fraud, 0)) AS fraud_count,
            ROUND(SUM(COALESCE(is_fraud, 0)) / COUNT(*), 4) AS fraud_rate,
            COUNT(DISTINCT account_id) AS active_accounts,
            COUNT(DISTINCT device_id) AS active_devices,
            SUM(COALESCE(is_bad_amount, 0)) AS bad_amount_txns
        FROM clean_transactions
        GROUP BY TO_DATE(txn_ts)
        """
    )

    return {
        "account_features": scalar_int(spark, "SELECT COUNT(*) FROM account_features"),
        "device_sharing": scalar_int(spark, "SELECT COUNT(*) FROM device_sharing"),
        "daily_txn_summary": scalar_int(spark, "SELECT COUNT(*) FROM daily_txn_summary"),
    }


def write_curated_outputs(spark: SparkSession, data_dir: Path, out_dir: Path) -> None:
    curated_dir = data_dir / "parquet" / "curated"
    curated_dir.mkdir(parents=True, exist_ok=True)

    print("Writing curated parquet feature tables.")
    spark.table("account_features").write.mode("overwrite").parquet(
        str(curated_dir / "account_features")
    )
    spark.table("device_sharing").write.mode("overwrite").parquet(
        str(curated_dir / "device_sharing")
    )
    spark.table("daily_txn_summary").write.mode("overwrite").parquet(
        str(curated_dir / "daily_txn_summary")
    )

    print("Writing CSV previews.")
    write_single_csv(
        spark.sql(
            """
            SELECT *
            FROM account_features
            ORDER BY label_is_fraud_account DESC, total_txns DESC, account_id
            LIMIT 50
            """
        ),
        out_dir / "account_features_preview.csv",
    )
    write_single_csv(
        spark.sql(
            """
            SELECT *
            FROM device_sharing
            ORDER BY distinct_accounts DESC, total_txns DESC, device_id
            LIMIT 50
            """
        ),
        out_dir / "device_sharing_top.csv",
    )
    write_single_csv(
        spark.sql(
            """
            SELECT *
            FROM daily_txn_summary
            ORDER BY txn_day
            """
        ),
        out_dir / "daily_txn_summary.csv",
    )


def main() -> None:
    args = parse_args()
    print("Starting fraud Hive Spark SQL pipeline.")
    print(f"Data directory: {args.data_dir}")
    print(f"Output directory: {args.out_dir}")

    spark = build_spark()
    try:
        metrics = register_raw_tables(spark, args.data_dir)
        metrics.update(clean_tables(spark))
        metrics.update(build_curated_tables(spark))
        write_curated_outputs(spark, args.data_dir, args.out_dir)
        write_profiling_summary(args.out_dir / "profiling_summary.txt", metrics)
        print("Wrote profiling summary.")
        print("Spark SQL pipeline complete.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

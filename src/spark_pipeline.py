"""Read the Parquet Hive-style warehouse and run Spark SQL to clean and build curated feature tables."""

from __future__ import annotations

import argparse
import os

from pyspark.sql import DataFrame, SparkSession


FUTURE_TXN_CUTOFF = "2026-06-01 00:00:00"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Clean fraud Parquet tables and build curated Spark SQL features."
    )
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--out-dir", default="outputs")
    parser.add_argument("--master", default="local[2]")
    return parser.parse_args()


def build_spark(master: str) -> SparkSession:
    spark = (
        SparkSession.builder.appName("fraud-hive-spark-pipeline")
        .master(master)
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def scalar_int(spark: SparkSession, sql_text: str) -> int:
    return int(spark.sql(sql_text).first()[0])


def write_csv_preview(df: DataFrame, path: str) -> None:
    df.toPandas().to_csv(path, index=False)


def register_raw_tables(spark: SparkSession, data_dir: str) -> tuple[int, int]:
    parquet_dir = os.path.join(data_dir, "parquet")
    accounts = spark.read.parquet(os.path.join(parquet_dir, "accounts"))
    devices = spark.read.parquet(os.path.join(parquet_dir, "devices"))
    transactions = spark.read.parquet(os.path.join(parquet_dir, "transactions"))

    accounts.createOrReplaceTempView("raw_accounts")
    devices.createOrReplaceTempView("raw_devices")
    transactions.createOrReplaceTempView("raw_transactions")

    print("Registered raw_accounts, raw_devices, and raw_transactions.")
    print("These Parquet directories stand in for Apache Hive external tables.")

    raw_accounts_count = accounts.count()
    raw_transactions_count = transactions.count()
    print(f"BEFORE raw_accounts rows: {raw_accounts_count}")
    print(f"BEFORE raw_transactions rows: {raw_transactions_count}")
    return raw_accounts_count, raw_transactions_count


def clean_tables(spark: SparkSession) -> tuple[int, int, int, int, int]:
    print("Cleaning accounts with Spark SQL window deduplication.")
    clean_accounts = spark.sql(
        """
        WITH ranked_accounts AS (
            SELECT
                account_id,
                signup_ts,
                COALESCE(NULLIF(UPPER(TRIM(country)), ''), 'UNKNOWN') AS country,
                CAST(account_age_days AS INT) AS account_age_days,
                is_flagged_history,
                ROW_NUMBER() OVER (PARTITION BY account_id ORDER BY signup_ts) AS rn
            FROM raw_accounts
            WHERE account_id IS NOT NULL
        )
        SELECT
            account_id,
            signup_ts,
            country,
            account_age_days,
            is_flagged_history
        FROM ranked_accounts
        WHERE rn = 1
        """
    )
    clean_accounts.createOrReplaceTempView("clean_accounts")

    print("Cleaning transactions with Spark SQL amount and timestamp rules.")
    clean_transactions = spark.sql(
        f"""
        WITH typed_transactions AS (
            SELECT
                txn_id,
                account_id,
                device_id,
                CAST(txn_ts AS TIMESTAMP) AS txn_ts,
                CAST(amount AS DOUBLE) AS amount,
                UPPER(TRIM(currency)) AS currency,
                merchant_category,
                status,
                ip_country,
                CASE
                    WHEN CAST(is_fraud AS STRING) IN ('1', 'true', 'TRUE', 'True') THEN 1
                    ELSE 0
                END AS is_fraud,
                fraud_type
            FROM raw_transactions
        )
        SELECT
            txn_id,
            account_id,
            device_id,
            txn_ts,
            amount,
            CASE
                -- Null out negatives, nulls, and outliers above 50000, matching
                -- the RDBMS cleansing in sql/03_clean.sql and the generator's
                -- own outlier definition (amount > 50000) in src/generate_data.py
                -- so the Spark and SQL cleaned_amount columns agree row for row.
                WHEN amount IS NULL OR amount < 0 OR amount > 50000 THEN NULL
                ELSE amount
            END AS cleaned_amount,
            currency,
            merchant_category,
            status,
            ip_country,
            is_fraud,
            fraud_type
        FROM typed_transactions
        WHERE txn_ts < TIMESTAMP'{FUTURE_TXN_CUTOFF}'
        """
    )
    clean_transactions.createOrReplaceTempView("clean_transactions")

    clean_accounts_count = clean_accounts.count()
    clean_transactions_count = clean_transactions.count()
    account_dupes_removed = scalar_int(
        spark,
        """
        SELECT COUNT(*) - COUNT(DISTINCT account_id)
        FROM raw_accounts
        WHERE account_id IS NOT NULL
        """,
    )
    transaction_far_future_rows_removed = scalar_int(
        spark,
        f"""
        SELECT COUNT(*)
        FROM raw_transactions
        WHERE CAST(txn_ts AS TIMESTAMP) >= TIMESTAMP'{FUTURE_TXN_CUTOFF}'
        """,
    )
    transaction_rows_dropped = scalar_int(spark, "SELECT COUNT(*) FROM raw_transactions") - (
        clean_transactions_count
    )

    print(f"AFTER clean_accounts rows: {clean_accounts_count}")
    print(f"AFTER clean_transactions rows: {clean_transactions_count}")
    print(f"Account duplicate rows removed: {account_dupes_removed}")
    print(f"Transaction rows dropped: {transaction_rows_dropped}")
    return (
        clean_accounts_count,
        clean_transactions_count,
        account_dupes_removed,
        transaction_far_future_rows_removed,
        transaction_rows_dropped,
    )


def build_curated_tables(spark: SparkSession) -> tuple[DataFrame, DataFrame, DataFrame]:
    print("Building account_features with Spark SQL aggregation.")
    account_features = spark.sql(
        """
        WITH account_rollup AS (
            SELECT
                account_id,
                COUNT(*) AS total_txns,
                SUM(cleaned_amount) AS total_amount,
                AVG(CASE WHEN UPPER(status) = 'APPROVED' THEN 1.0 ELSE 0.0 END) AS approved_rate,
                COUNT(DISTINCT device_id) AS distinct_devices,
                COUNT(DISTINCT ip_country) AS distinct_ip_countries,
                COUNT(*) / (DATEDIFF(MAX(txn_ts), MIN(txn_ts)) + 1) AS txns_per_active_day,
                MIN(txn_ts) AS first_txn_ts,
                MAX(txn_ts) AS last_txn_ts,
                MAX(is_fraud) AS label_is_fraud
            FROM clean_transactions
            WHERE account_id IS NOT NULL
            GROUP BY account_id
        )
        SELECT
            r.account_id,
            r.total_txns,
            r.total_amount,
            r.approved_rate,
            r.distinct_devices,
            r.distinct_ip_countries,
            r.txns_per_active_day,
            r.first_txn_ts,
            r.last_txn_ts,
            r.label_is_fraud
        FROM account_rollup r
        LEFT JOIN clean_accounts a
            ON r.account_id = a.account_id
        """
    )
    account_features.createOrReplaceTempView("account_features")

    print("Building device_sharing with Spark SQL grouping.")
    device_sharing = spark.sql(
        """
        WITH device_rollup AS (
            SELECT
                device_id,
                COUNT(DISTINCT account_id) AS distinct_accounts,
                COUNT(*) AS total_txns,
                CASE WHEN COUNT(DISTINCT account_id) > 5 THEN 1 ELSE 0 END AS high_sharing
            FROM clean_transactions
            WHERE device_id IS NOT NULL
            GROUP BY device_id
        )
        SELECT
            d.device_id,
            d.distinct_accounts,
            d.total_txns,
            d.high_sharing
        FROM device_rollup d
        LEFT JOIN raw_devices rd
            ON d.device_id = rd.device_id
        """
    )
    device_sharing.createOrReplaceTempView("device_sharing")

    print("Building daily_txn_summary with Spark SQL grouping and window ordering.")
    daily_txn_summary = spark.sql(
        """
        WITH daily_rollup AS (
            SELECT
                DATE(txn_ts) AS day,
                COUNT(*) AS txn_count,
                SUM(cleaned_amount) AS total_amount,
                SUM(is_fraud) AS fraud_count,
                AVG(CAST(is_fraud AS DOUBLE)) AS fraud_rate
            FROM clean_transactions
            GROUP BY DATE(txn_ts)
        ),
        ordered_daily AS (
            SELECT
                day,
                txn_count,
                total_amount,
                fraud_count,
                fraud_rate,
                ROW_NUMBER() OVER (ORDER BY day) AS day_sequence
            FROM daily_rollup
        )
        SELECT
            day,
            txn_count,
            total_amount,
            fraud_count,
            fraud_rate
        FROM ordered_daily
        ORDER BY day_sequence
        """
    )
    daily_txn_summary.createOrReplaceTempView("daily_txn_summary")

    return account_features, device_sharing, daily_txn_summary


def write_curated_tables(
    account_features: DataFrame,
    device_sharing: DataFrame,
    daily_txn_summary: DataFrame,
    data_dir: str,
) -> None:
    curated_dir = os.path.join(data_dir, "parquet", "curated")
    print("Writing curated Parquet tables.")
    account_features.write.mode("overwrite").parquet(
        os.path.join(curated_dir, "account_features")
    )
    device_sharing.write.mode("overwrite").parquet(
        os.path.join(curated_dir, "device_sharing")
    )
    daily_txn_summary.write.mode("overwrite").parquet(
        os.path.join(curated_dir, "daily_txn_summary")
    )


def write_outputs(
    spark: SparkSession,
    out_dir: str,
    metrics: dict[str, int],
) -> None:
    os.makedirs(out_dir, exist_ok=True)
    print("Writing CSV previews.")
    write_csv_preview(
        spark.sql(
            """
            SELECT *
            FROM account_features
            ORDER BY total_amount DESC
            LIMIT 50
            """
        ),
        os.path.join(out_dir, "account_features_preview.csv"),
    )
    write_csv_preview(
        spark.sql(
            """
            SELECT *
            FROM device_sharing
            ORDER BY distinct_accounts DESC
            LIMIT 50
            """
        ),
        os.path.join(out_dir, "device_sharing_top.csv"),
    )
    write_csv_preview(
        spark.sql(
            """
            SELECT *
            FROM daily_txn_summary
            ORDER BY day
            """
        ),
        os.path.join(out_dir, "daily_txn_summary.csv"),
    )

    print("Writing profiling summary.")
    summary_lines = [
        "Fraud Spark SQL profiling summary",
        "",
        f"raw_accounts: {metrics['raw_accounts']}",
        f"clean_accounts: {metrics['clean_accounts']}",
        f"raw_transactions: {metrics['raw_transactions']}",
        f"clean_transactions: {metrics['clean_transactions']}",
        f"account_duplicate_rows_removed: {metrics['account_dupes_removed']}",
        f"transaction_far_future_rows_removed: {metrics['transaction_far_future_rows_removed']}",
        f"transaction_rows_dropped: {metrics['transaction_rows_dropped']}",
        "",
        f"account_features_rows: {metrics['account_features']}",
        f"device_sharing_rows: {metrics['device_sharing']}",
        f"daily_txn_summary_rows: {metrics['daily_txn_summary']}",
    ]
    with open(os.path.join(out_dir, "profiling_summary.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(summary_lines) + "\n")


def main() -> None:
    args = parse_args()
    spark = build_spark(args.master)
    try:
        raw_accounts_count, raw_transactions_count = register_raw_tables(
            spark, args.data_dir
        )
        (
            clean_accounts_count,
            clean_transactions_count,
            account_dupes_removed,
            transaction_far_future_rows_removed,
            transaction_rows_dropped,
        ) = clean_tables(spark)

        account_features, device_sharing, daily_txn_summary = build_curated_tables(spark)
        write_curated_tables(
            account_features,
            device_sharing,
            daily_txn_summary,
            args.data_dir,
        )

        metrics = {
            "raw_accounts": raw_accounts_count,
            "clean_accounts": clean_accounts_count,
            "raw_transactions": raw_transactions_count,
            "clean_transactions": clean_transactions_count,
            "account_dupes_removed": account_dupes_removed,
            "transaction_far_future_rows_removed": transaction_far_future_rows_removed,
            "transaction_rows_dropped": transaction_rows_dropped,
            "account_features": account_features.count(),
            "device_sharing": device_sharing.count(),
            "daily_txn_summary": daily_txn_summary.count(),
        }
        write_outputs(spark, args.out_dir, metrics)

        print(f"Curated account_features rows: {metrics['account_features']}")
        print(f"Curated device_sharing rows: {metrics['device_sharing']}")
        print(f"Curated daily_txn_summary rows: {metrics['daily_txn_summary']}")
        print("SPARK PIPELINE COMPLETE")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

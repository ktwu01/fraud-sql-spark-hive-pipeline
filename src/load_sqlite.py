"""Load raw fraud demo data into SQLite.

The raw table layout mirrors the educational RDBMS schema used by the SQL
scripts in this repository. The same logical schema and ANSI-style SQL can run
on PostgreSQL, MySQL, and Microsoft SQL Server with the type and date-function
dialect tweaks documented in the SQL files.
"""

from __future__ import annotations

import argparse
import sqlite3
from pathlib import Path

import pandas as pd


RAW_COLUMNS: dict[str, list[str]] = {
    "accounts": [
        "account_id",
        "signup_ts",
        "country",
        "account_age_days",
        "is_flagged_history",
        "synthetic_data_note",
    ],
    "devices": [
        "device_id",
        "device_type",
        "os_version",
        "synthetic_data_note",
    ],
    "transactions": [
        "txn_id",
        "account_id",
        "device_id",
        "txn_ts",
        "amount",
        "currency",
        "merchant_category",
        "status",
        "ip_country",
        "counterparty_account_id",
        "is_fraud",
        "fraud_type",
        "synthetic_data_note",
    ],
}


CREATE_TABLE_SQL = {
    "accounts": """
        CREATE TABLE accounts (
            account_id TEXT,
            signup_ts TEXT,
            country TEXT,
            account_age_days INTEGER,
            is_flagged_history INTEGER,
            synthetic_data_note TEXT
        )
    """,
    "devices": """
        CREATE TABLE devices (
            device_id TEXT,
            device_type TEXT,
            os_version TEXT,
            synthetic_data_note TEXT
        )
    """,
    "transactions": """
        CREATE TABLE transactions (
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
        )
    """,
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Load raw fraud demo Parquet or sample CSV data into SQLite."
    )
    parser.add_argument("--data-dir", default="data", help="Data directory to read from.")
    parser.add_argument(
        "--db",
        default="data/sqlite/fraud.db",
        help="SQLite database path to create or replace.",
    )
    return parser.parse_args()


def parquet_parts(data_dir: Path, table_name: str) -> list[Path]:
    table_dir = data_dir / "parquet" / table_name
    if not table_dir.exists():
        return []
    return sorted(table_dir.glob("*.parquet"))


def read_parquet_table(data_dir: Path, table_name: str) -> pd.DataFrame:
    parts = parquet_parts(data_dir, table_name)
    if not parts:
        raise FileNotFoundError(f"No Parquet parts found for {table_name}")
    frames = [pd.read_parquet(part) for part in parts]
    return pd.concat(frames, ignore_index=True)


def read_sample_table(data_dir: Path, table_name: str) -> pd.DataFrame:
    sample_path = data_dir / "sample" / f"{table_name}_sample.csv"
    if not sample_path.exists():
        raise FileNotFoundError(f"Missing sample CSV: {sample_path}")
    return pd.read_csv(sample_path)


def normalize_columns(table_name: str, frame: pd.DataFrame) -> pd.DataFrame:
    frame = frame.copy()
    for column in RAW_COLUMNS[table_name]:
        if column not in frame.columns:
            frame[column] = pd.NA
    return frame[RAW_COLUMNS[table_name]]


def load_raw_frames(data_dir: Path) -> tuple[dict[str, pd.DataFrame], str]:
    try:
        frames = {
            table_name: normalize_columns(
                table_name,
                read_parquet_table(data_dir, table_name),
            )
            for table_name in RAW_COLUMNS
        }
        return frames, "parquet"
    except Exception as exc:
        print(f"Parquet load unavailable, falling back to sample CSVs: {exc}")

    frames = {
        table_name: normalize_columns(
            table_name,
            read_sample_table(data_dir, table_name),
        )
        for table_name in RAW_COLUMNS
    }
    return frames, "sample_csv"


def prepare_for_sqlite(frame: pd.DataFrame) -> pd.DataFrame:
    output = frame.copy()
    for column in output.columns:
        if pd.api.types.is_datetime64_any_dtype(output[column]):
            output[column] = output[column].dt.strftime("%Y-%m-%d %H:%M:%S")
        if pd.api.types.is_bool_dtype(output[column]):
            output[column] = output[column].astype("Int64")
    return output.where(pd.notna(output), None)


def create_tables(connection: sqlite3.Connection) -> None:
    cursor = connection.cursor()
    for table_name in RAW_COLUMNS:
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        cursor.execute(CREATE_TABLE_SQL[table_name])
    connection.commit()


def insert_frames(connection: sqlite3.Connection, frames: dict[str, pd.DataFrame]) -> None:
    for table_name, frame in frames.items():
        prepared = prepare_for_sqlite(frame)
        prepared.to_sql(table_name, connection, if_exists="append", index=False)
    connection.commit()


def print_counts(connection: sqlite3.Connection, source: str, db_path: Path) -> None:
    print(f"Loaded raw fraud demo data from {source} into {db_path}")
    for table_name in RAW_COLUMNS:
        count = connection.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
        print(f"{table_name}: {count} rows")


def main() -> None:
    args = parse_args()
    data_dir = Path(args.data_dir)
    db_path = Path(args.db)
    db_path.parent.mkdir(parents=True, exist_ok=True)

    frames, source = load_raw_frames(data_dir)
    with sqlite3.connect(db_path) as connection:
        create_tables(connection)
        insert_frames(connection, frames)
        print_counts(connection, source, db_path)


if __name__=="__main__":
    main()

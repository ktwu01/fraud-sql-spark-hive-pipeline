#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
cd "$SCRIPT_DIR"

if [[ -n "${PYTHON:-}" ]]; then
    PY="$PYTHON"
elif [[ -e "../.venv-shared/bin/python" ]]; then
    PY="../.venv-shared/bin/python"
else
    PY="python3"
fi

echo "Using Python interpreter: $PY"

if [[ -x /usr/libexec/java_home ]]; then
    export JAVA_HOME=$(/usr/libexec/java_home)
    echo "Using JAVA_HOME: $JAVA_HOME"
fi

mkdir -p outputs data

banner() {
    echo
    echo "============================================================"
    echo "$1"
    echo "============================================================"
}

run_sqlite_with_python() {
    local output_file=$1
    shift

    "$PY" - "data/sqlite/fraud.db" "$output_file" "$@" <<'PY_SQLITE'
from __future__ import annotations

import sqlite3
import sys
import re
from pathlib import Path


db_path = Path(sys.argv[1])
output_path = Path(sys.argv[2])
script_paths = [Path(value) for value in sys.argv[3:]]
COMMENT_PATTERN = re.compile(r"/\*.*?\*/|--[^\n]*", re.DOTALL)


def statements_from_scripts(paths: list[Path]) -> list[str]:
    statements: list[str] = []
    pending = ""
    for path in paths:
        with path.open(encoding="utf-8") as handle:
            for line in handle:
                pending += line
                if sqlite3.complete_statement(pending):
                    statement = pending.strip()
                    if statement:
                        statements.append(statement)
                    pending = ""
        if pending.strip():
            raise RuntimeError(f"Incomplete SQL statement in {path}")
    return statements


def format_value(value: object) -> str:
    return "" if value is None else str(value)


def returns_rows(statement: str) -> bool:
    cleaned = COMMENT_PATTERN.sub(" ", statement).strip()
    if not cleaned:
        return False
    return cleaned.split(None, 1)[0].upper() in {"SELECT", "WITH", "VALUES", "PRAGMA"}


output_path.parent.mkdir(parents=True, exist_ok=True)

with sqlite3.connect(db_path) as connection, output_path.open("w", encoding="utf-8") as output:
    pending_script: list[str] = []
    for statement in statements_from_scripts(script_paths):
        if returns_rows(statement):
            if pending_script:
                connection.executescript("\n".join(pending_script))
                pending_script = []
            result = connection.execute(statement)
            for row in result.fetchall():
                output.write("|".join(format_value(value) for value in row) + "\n")
        else:
            pending_script.append(statement)
    if pending_script:
        connection.executescript("\n".join(pending_script))
    connection.commit()
PY_SQLITE
}

banner "STEP 1: GENERATE DATA"
"$PY" src/generate_data.py

banner "STEP 2: RUN SPARK PIPELINE"
"$PY" src/spark_pipeline.py

banner "STEP 3: LOAD SQLITE DATABASE"
"$PY" src/load_sqlite.py

banner "STEP 4: RUN ANSI SQL AGAINST SQLITE"
if command -v sqlite3 >/dev/null; then
    echo "Using sqlite3 CLI: $(command -v sqlite3)"
    sqlite3 data/sqlite/fraud.db < sql/01_schema.sql > outputs/sql_01_schema.txt
    sqlite3 data/sqlite/fraud.db < sql/03_clean.sql > outputs/sql_03_clean.txt
    sqlite3 data/sqlite/fraud.db < sql/02_profile.sql > outputs/sql_02_profile.txt
    cat sql/03_clean.sql sql/04_features.sql | sqlite3 data/sqlite/fraud.db > outputs/sql_04_features.txt
    cat sql/03_clean.sql sql/04_features.sql sql/05_fraud_signals.sql | sqlite3 data/sqlite/fraud.db > outputs/sql_05_fraud_signals.txt
else
    echo "sqlite3 CLI not found. Falling back to Python sqlite3 module."
    run_sqlite_with_python outputs/sql_01_schema.txt sql/01_schema.sql
    run_sqlite_with_python outputs/sql_03_clean.txt sql/03_clean.sql
    run_sqlite_with_python outputs/sql_02_profile.txt sql/02_profile.sql
    run_sqlite_with_python outputs/sql_04_features.txt sql/03_clean.sql sql/04_features.sql
    run_sqlite_with_python outputs/sql_05_fraud_signals.txt sql/03_clean.sql sql/04_features.sql sql/05_fraud_signals.sql
fi

banner "PIPELINE COMPLETE"
echo "Key files written under outputs/:"
echo "  outputs/profiling_summary.txt"
echo "  outputs/account_features_preview.csv"
echo "  outputs/device_sharing_top.csv"
echo "  outputs/daily_txn_summary.csv"
echo "  outputs/sql_01_schema.txt"
echo "  outputs/sql_02_profile.txt"
echo "  outputs/sql_03_clean.txt"
echo "  outputs/sql_04_features.txt"
echo "  outputs/sql_05_fraud_signals.txt"

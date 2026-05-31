"""Generate fake educational fraud data with planted patterns."""

from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd


DATA_NOTE = "SYNTHETIC_FAKE_EDUCATIONAL_DATA"
END_TS = pd.Timestamp("2026-05-01 00:00:00")
START_TS = END_TS - pd.Timedelta(days=365)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate synthetic fake educational fraud data."
    )
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--outdir", type=Path, default=Path("data"))
    return parser.parse_args()


def random_datetimes(
    rng: np.random.Generator,
    start: pd.Timestamp,
    end: pd.Timestamp,
    n_rows: int,
) -> pd.Series:
    span_seconds = int((end - start).total_seconds())
    offsets = rng.integers(0, span_seconds, size=n_rows)
    return pd.Series(start + pd.to_timedelta(offsets, unit="s"))


def make_accounts(rng: np.random.Generator) -> tuple[pd.DataFrame, dict[str, int]]:
    n_accounts = 5000
    account_ids = np.array([f"acc_{idx:05d}" for idx in range(1, n_accounts + 1)])
    countries = np.array(["US", "CA", "GB", "DE", "FR", "BR", "IN", "AU"])
    country_probs = np.array([0.56, 0.09, 0.08, 0.06, 0.05, 0.06, 0.06, 0.04])

    signup_ts = random_datetimes(rng, START_TS, END_TS, n_accounts)
    country = rng.choice(countries, size=n_accounts, p=country_probs).astype(object)
    flagged_history = rng.random(n_accounts) < 0.045

    null_country_idx = rng.choice(n_accounts, size=90, replace=False)
    country[null_country_idx] = None

    messy_candidates = np.setdiff1d(np.arange(n_accounts), null_country_idx)
    messy_idx = rng.choice(messy_candidates, size=140, replace=False)
    messy_values = np.array([" us ", "US", "Us", " ca ", "Gb ", " de", "BR "])
    country[messy_idx] = rng.choice(messy_values, size=len(messy_idx))

    accounts = pd.DataFrame(
        {
            "account_id": account_ids,
            "signup_ts": signup_ts,
            "country": country,
            "account_age_days": (END_TS - signup_ts).dt.days,
            "is_flagged_history": flagged_history,
            "synthetic_data_note": DATA_NOTE,
        }
    )

    dup_idx = rng.choice(n_accounts, size=75, replace=False)
    duplicate_rows = accounts.iloc[dup_idx].copy()
    accounts_raw = (
        pd.concat([accounts, duplicate_rows], ignore_index=True)
        .sample(frac=1.0, random_state=17)
        .reset_index(drop=True)
    )

    metrics = {
        "account_duplicate_rows": int(accounts_raw.duplicated("account_id").sum()),
        "account_null_country": int(accounts_raw["country"].isna().sum()),
        "account_messy_country": int(
            accounts_raw["country"]
            .dropna()
            .astype(str)
            .map(lambda value: value != value.strip().upper())
            .sum()
        ),
    }
    return accounts_raw, metrics


def make_devices(rng: np.random.Generator) -> tuple[pd.DataFrame, np.ndarray]:
    n_devices = 3000
    device_ids = np.array([f"dev_{idx:05d}" for idx in range(1, n_devices + 1)])
    device_type = rng.choice(
        np.array(["ios", "android", "web"]),
        size=n_devices,
        p=np.array([0.36, 0.42, 0.22]),
    )

    os_versions: list[str] = []
    for dtype in device_type:
        if dtype == "ios":
            version = rng.choice(["16.7", "17.1", "17.4", "18.0"], p=[0.18, 0.30, 0.34, 0.18])
            os_versions.append(f"iOS {version}")
        elif dtype == "android":
            version = rng.choice(["11", "12", "13", "14", "15"], p=[0.08, 0.18, 0.28, 0.34, 0.12])
            os_versions.append(f"Android {version}")
        else:
            version = rng.choice(["Chrome 122", "Chrome 123", "Safari 17", "Firefox 124"])
            os_versions.append(version)

    devices = pd.DataFrame(
        {
            "device_id": device_ids,
            "device_type": device_type,
            "os_version": os_versions,
            "synthetic_data_note": DATA_NOTE,
        }
    )

    shared_device_ids = rng.choice(device_ids, size=45, replace=False)
    return devices, shared_device_ids


def normalize_country(value: object) -> str:
    if pd.isna(value):
        return "US"
    cleaned = str(value).strip().upper()
    return cleaned if cleaned else "US"


def different_country(rng: np.random.Generator, home_country: str) -> str:
    options = np.array(["US", "CA", "GB", "DE", "FR", "BR", "IN", "AU", "SG", "MX"])
    choices = options[options != home_country]
    return str(rng.choice(choices))


def lognormal_amounts(rng: np.random.Generator, n_rows: int) -> np.ndarray:
    return np.round(rng.lognormal(mean=3.55, sigma=0.9, size=n_rows), 2)


def make_base_transactions(
    rng: np.random.Generator,
    n_rows: int,
    accounts: pd.DataFrame,
    devices: pd.DataFrame,
    shared_device_ids: np.ndarray,
) -> pd.DataFrame:
    unique_accounts = accounts.drop_duplicates("account_id").reset_index(drop=True)
    account_ids = unique_accounts["account_id"].to_numpy()
    device_ids = devices["device_id"].to_numpy()
    account_country = dict(
        zip(
            unique_accounts["account_id"],
            unique_accounts["country"].map(normalize_country),
        )
    )

    chosen_accounts = rng.choice(account_ids, size=n_rows, replace=True)
    chosen_devices = rng.choice(device_ids, size=n_rows, replace=True)
    shared_mask = rng.random(n_rows) < 0.09
    chosen_devices[shared_mask] = rng.choice(shared_device_ids, size=int(shared_mask.sum()), replace=True)

    base_home_country = np.array([account_country[account_id] for account_id in chosen_accounts])
    ip_country = base_home_country.astype(object)
    roaming_mask = rng.random(n_rows) < 0.11
    roaming_positions = np.flatnonzero(roaming_mask)
    for pos in roaming_positions:
        ip_country[pos] = different_country(rng, str(base_home_country[pos]))

    categories = np.array(
        [
            "grocery",
            "fuel",
            "restaurant",
            "electronics",
            "travel",
            "gift_cards",
            "marketplace",
            "money_transfer",
            "gaming",
        ]
    )
    category_probs = np.array([0.18, 0.10, 0.18, 0.10, 0.08, 0.05, 0.16, 0.06, 0.09])

    transactions = pd.DataFrame(
        {
            "account_id": chosen_accounts,
            "device_id": chosen_devices,
            "txn_ts": random_datetimes(rng, START_TS, END_TS + pd.Timedelta(days=7), n_rows),
            "amount": lognormal_amounts(rng, n_rows),
            "currency": rng.choice(np.array(["USD", "usd", "Usd", "CAD", "EUR"]), size=n_rows, p=[0.88, 0.05, 0.02, 0.03, 0.02]),
            "merchant_category": rng.choice(categories, size=n_rows, p=category_probs),
            "status": rng.choice(np.array(["approved", "declined"]), size=n_rows, p=[0.91, 0.09]),
            "ip_country": ip_country,
            "counterparty_account_id": pd.Series([None] * n_rows, dtype=object),
            "is_fraud": False,
            "fraud_type": "none",
            "synthetic_data_note": DATA_NOTE,
        }
    )
    return transactions


def make_account_takeover(
    rng: np.random.Generator,
    accounts: pd.DataFrame,
    shared_device_ids: np.ndarray,
    reserved_accounts: set[str],
) -> tuple[pd.DataFrame, set[str]]:
    unique_accounts = accounts.drop_duplicates("account_id").reset_index(drop=True)
    account_country = dict(
        zip(unique_accounts["account_id"], unique_accounts["country"].map(normalize_country))
    )
    candidate_ids = [account_id for account_id in unique_accounts["account_id"] if account_id not in reserved_accounts]
    selected = rng.choice(np.array(candidate_ids), size=120, replace=False)
    used_accounts = set(map(str, selected))
    rows: list[dict[str, object]] = []

    for account_id in selected:
        home_country = account_country[str(account_id)]
        takeover_country = different_country(rng, home_country)
        takeover_device = str(rng.choice(shared_device_ids[:20]))
        burst_start = START_TS + pd.Timedelta(days=int(rng.integers(210, 350)))
        burst_start += pd.Timedelta(minutes=int(rng.integers(0, 24 * 60)))
        for attempt in range(8):
            rows.append(
                {
                    "account_id": str(account_id),
                    "device_id": takeover_device,
                    "txn_ts": burst_start + pd.Timedelta(minutes=int(attempt * 3 + rng.integers(0, 2))),
                    "amount": float(np.round(rng.lognormal(mean=5.55, sigma=0.45), 2)),
                    "currency": "USD",
                    "merchant_category": str(rng.choice(["electronics", "gift_cards", "travel"])),
                    "status": str(rng.choice(["approved", "declined"], p=[0.76, 0.24])),
                    "ip_country": takeover_country,
                    "counterparty_account_id": None,
                    "is_fraud": True,
                    "fraud_type": "account_takeover",
                    "synthetic_data_note": DATA_NOTE,
                }
            )

    return pd.DataFrame(rows), used_accounts


def make_payment_fraud(
    rng: np.random.Generator,
    accounts: pd.DataFrame,
    devices: pd.DataFrame,
    reserved_accounts: set[str],
) -> tuple[pd.DataFrame, set[str]]:
    unique_accounts = accounts.drop_duplicates("account_id").reset_index(drop=True)
    account_country = dict(
        zip(unique_accounts["account_id"], unique_accounts["country"].map(normalize_country))
    )
    account_ids = [account_id for account_id in unique_accounts["account_id"] if account_id not in reserved_accounts]
    device_ids = devices["device_id"].to_numpy()
    selected = rng.choice(np.array(account_ids), size=170, replace=False)
    used_accounts = set(map(str, selected))
    rows: list[dict[str, object]] = []

    for account_id in selected:
        device_id = str(rng.choice(device_ids))
        home_country = account_country[str(account_id)]
        burst_start = START_TS + pd.Timedelta(days=int(rng.integers(120, 360)))
        burst_start += pd.Timedelta(minutes=int(rng.integers(0, 24 * 60)))
        category = str(rng.choice(["electronics", "gift_cards", "travel"]))
        attempts = int(rng.integers(6, 9))
        base_amount = float(rng.choice([149.99, 299.99, 499.99, 999.99, 1499.99]))
        for attempt in range(attempts):
            status = "approved" if attempt == attempts - 1 else "declined"
            multiplier = 1.0 + (attempt * 0.07) + float(rng.normal(0, 0.02))
            rows.append(
                {
                    "account_id": str(account_id),
                    "device_id": device_id,
                    "txn_ts": burst_start + pd.Timedelta(minutes=int(attempt * 2 + rng.integers(0, 2))),
                    "amount": float(np.round(max(5.0, base_amount * multiplier), 2)),
                    "currency": str(rng.choice(["USD", "usd", "Usd"], p=[0.82, 0.12, 0.06])),
                    "merchant_category": category,
                    "status": status,
                    "ip_country": home_country,
                    "counterparty_account_id": None,
                    "is_fraud": True,
                    "fraud_type": "payment_fraud",
                    "synthetic_data_note": DATA_NOTE,
                }
            )

    return pd.DataFrame(rows), used_accounts


def make_collusion_ring(
    rng: np.random.Generator,
    accounts: pd.DataFrame,
    shared_device_ids: np.ndarray,
    reserved_accounts: set[str],
) -> tuple[pd.DataFrame, set[str]]:
    unique_accounts = accounts.drop_duplicates("account_id").reset_index(drop=True)
    account_country = dict(
        zip(unique_accounts["account_id"], unique_accounts["country"].map(normalize_country))
    )
    account_ids = np.array(
        [account_id for account_id in unique_accounts["account_id"] if account_id not in reserved_accounts]
    )
    used_accounts: set[str] = set()
    rows: list[dict[str, object]] = []

    ring_count = 8
    ring_size = 25
    for ring_id in range(ring_count):
        available = np.array([account_id for account_id in account_ids if account_id not in used_accounts])
        ring_accounts = rng.choice(available, size=ring_size, replace=False)
        ring_devices = rng.choice(shared_device_ids[20:], size=2, replace=False)
        used_accounts.update(map(str, ring_accounts))
        ring_start = START_TS + pd.Timedelta(days=int(rng.integers(250, 360)))
        ring_start += pd.Timedelta(hours=int(rng.integers(0, 18)))
        ring_country = str(rng.choice(["US", "CA", "GB", "SG", "MX"]))

        for idx, account_id in enumerate(ring_accounts):
            counterparties = np.array([value for value in ring_accounts if value != account_id])
            for step in range(4):
                counterparty = str(rng.choice(counterparties))
                rows.append(
                    {
                        "account_id": str(account_id),
                        "device_id": str(ring_devices[(idx + step) % len(ring_devices)]),
                        "txn_ts": ring_start + pd.Timedelta(minutes=int(step * 7 + rng.integers(0, 6))),
                        "amount": float(np.round(rng.lognormal(mean=4.75, sigma=0.35), 2)),
                        "currency": "USD",
                        "merchant_category": str(rng.choice(["marketplace", "money_transfer"])),
                        "status": "approved",
                        "ip_country": ring_country if step % 2 == 0 else account_country[str(account_id)],
                        "counterparty_account_id": counterparty,
                        "is_fraud": True,
                        "fraud_type": "collusion_ring",
                        "synthetic_data_note": DATA_NOTE,
                    }
                )

    return pd.DataFrame(rows), used_accounts


def apply_transaction_messiness(
    rng: np.random.Generator,
    transactions: pd.DataFrame,
) -> tuple[pd.DataFrame, dict[str, int]]:
    n_rows = len(transactions)
    transactions = transactions.copy()

    null_amount_idx = rng.choice(n_rows, size=140, replace=False)
    transactions.loc[null_amount_idx, "amount"] = np.nan

    remaining = np.setdiff1d(np.arange(n_rows), null_amount_idx)
    negative_idx = rng.choice(remaining, size=85, replace=False)
    transactions.loc[negative_idx, "amount"] = -np.round(
        rng.lognormal(mean=3.3, sigma=0.6, size=len(negative_idx)),
        2,
    )

    remaining = np.setdiff1d(remaining, negative_idx)
    outlier_idx = rng.choice(remaining, size=25, replace=False)
    transactions.loc[outlier_idx, "amount"] = np.round(
        rng.lognormal(mean=11.0, sigma=0.35, size=len(outlier_idx)),
        2,
    )

    future_idx = rng.choice(n_rows, size=12, replace=False)
    future_values = [
        pd.Timestamp("2036-05-01 00:00:00"),
        pd.Timestamp("2099-01-01 12:00:00"),
        pd.Timestamp("2042-02-02 02:02:02"),
    ]
    for pos, row_idx in enumerate(future_idx):
        transactions.loc[row_idx, "txn_ts"] = future_values[pos % len(future_values)]

    messy_currency_idx = rng.choice(n_rows, size=220, replace=False)
    transactions.loc[messy_currency_idx, "currency"] = rng.choice(
        np.array([" usd ", "USD ", "usd", "Usd"]),
        size=len(messy_currency_idx),
    )

    transactions = (
        transactions.sample(frac=1.0, random_state=31)
        .reset_index(drop=True)
        .assign(txn_id=lambda frame: [f"txn_{idx:06d}" for idx in range(1, len(frame) + 1)])
    )
    ordered_cols = [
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
    ]
    transactions = transactions[ordered_cols]

    metrics = {
        "transaction_null_amount": int(transactions["amount"].isna().sum()),
        "transaction_negative_amount": int((transactions["amount"] < 0).sum()),
        "transaction_absurd_amount": int((transactions["amount"] > 50000).sum()),
        "transaction_future_timestamps": int((transactions["txn_ts"] > END_TS + pd.Timedelta(days=30)).sum()),
        "transaction_messy_currency": int(
            transactions["currency"].astype(str).map(lambda value: value != value.strip().upper()).sum()
        ),
    }
    return transactions, metrics


def make_transactions(
    rng: np.random.Generator,
    accounts: pd.DataFrame,
    devices: pd.DataFrame,
    shared_device_ids: np.ndarray,
) -> tuple[pd.DataFrame, dict[str, int]]:
    reserved_accounts: set[str] = set()
    ato, used = make_account_takeover(rng, accounts, shared_device_ids, reserved_accounts)
    reserved_accounts.update(used)

    payment, used = make_payment_fraud(rng, accounts, devices, reserved_accounts)
    reserved_accounts.update(used)

    collusion, used = make_collusion_ring(rng, accounts, shared_device_ids, reserved_accounts)
    reserved_accounts.update(used)

    n_total = 50000
    n_fraud = len(ato) + len(payment) + len(collusion)
    base = make_base_transactions(
        rng,
        n_total - n_fraud,
        accounts,
        devices,
        shared_device_ids,
    )

    transactions = pd.concat([base, ato, payment, collusion], ignore_index=True)
    transactions, messy_metrics = apply_transaction_messiness(rng, transactions)
    pattern_metrics = {
        "account_takeover_transactions": int(len(ato)),
        "payment_fraud_transactions": int(len(payment)),
        "collusion_ring_transactions": int(len(collusion)),
    }
    return transactions, {**pattern_metrics, **messy_metrics}


def write_outputs(
    outdir: Path,
    accounts: pd.DataFrame,
    devices: pd.DataFrame,
    transactions: pd.DataFrame,
) -> None:
    sample_dir = outdir / "sample"
    parquet_dir = outdir / "parquet"
    sample_dir.mkdir(parents=True, exist_ok=True)
    (parquet_dir / "accounts").mkdir(parents=True, exist_ok=True)
    (parquet_dir / "devices").mkdir(parents=True, exist_ok=True)
    (parquet_dir / "transactions").mkdir(parents=True, exist_ok=True)

    account_sample = accounts.sample(n=200, random_state=101)
    device_sample = devices.sample(n=200, random_state=102)

    fraud_sample = transactions[transactions["is_fraud"]].sample(n=160, random_state=103)
    nonfraud_sample = transactions[~transactions["is_fraud"]].sample(n=340, random_state=104)
    transaction_sample = (
        pd.concat([fraud_sample, nonfraud_sample], ignore_index=True)
        .sample(frac=1.0, random_state=105)
        .reset_index(drop=True)
    )

    account_sample.to_csv(sample_dir / "accounts_sample.csv", index=False)
    device_sample.to_csv(sample_dir / "devices_sample.csv", index=False)
    transaction_sample.to_csv(sample_dir / "transactions_sample.csv", index=False)

    accounts.to_parquet(parquet_dir / "accounts" / "part-00000.parquet", index=False)
    devices.to_parquet(parquet_dir / "devices" / "part-00000.parquet", index=False)
    transactions.to_parquet(parquet_dir / "transactions" / "part-00000.parquet", index=False)


def print_summary(
    accounts: pd.DataFrame,
    devices: pd.DataFrame,
    transactions: pd.DataFrame,
    metrics: dict[str, int],
) -> None:
    fraud_count = int(transactions["is_fraud"].sum())
    prevalence = fraud_count / len(transactions)
    fraud_type_counts = transactions["fraud_type"].value_counts().sort_index()

    print("Synthetic fake educational fraud data generated")
    print(f"accounts rows: {len(accounts)}")
    print(f"devices rows: {len(devices)}")
    print(f"transactions rows: {len(transactions)}")
    print(f"fraud prevalence: {prevalence:.2%} ({fraud_count}/{len(transactions)})")
    print("fraud_type counts:")
    for fraud_type, count in fraud_type_counts.items():
        print(f"  {fraud_type}: {count}")
    print("injected messiness and planted pattern counts:")
    for key in sorted(metrics):
        print(f"  {key}: {metrics[key]}")


def main() -> None:
    args = parse_args()
    np.random.seed(args.seed)
    rng = np.random.default_rng(args.seed)

    accounts, account_metrics = make_accounts(rng)
    devices, shared_device_ids = make_devices(rng)
    transactions, transaction_metrics = make_transactions(
        rng,
        accounts,
        devices,
        shared_device_ids,
    )

    metrics = {**account_metrics, **transaction_metrics}
    print_summary(accounts, devices, transactions, metrics)
    write_outputs(args.outdir, accounts, devices, transactions)


if __name__ == "__main__":
    main()

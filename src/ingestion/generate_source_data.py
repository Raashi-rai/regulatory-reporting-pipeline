"""
Generates synthetic source data mimicking the upstream systems that feed a
bank's regulatory reporting platform.

Three source systems are simulated, each with its own quirks (different file
formats, naming conventions, and a realistic amount of dirty data) so the
downstream pipeline has something genuine to clean and reconcile:

    1. core_banking        -> customer master + accounts        (CSV)
    2. transactions_system -> daily transaction feed            (JSON lines)
    3. counterparty_ref    -> counterparty / country reference  (CSV)

The dirty-data injection (nulls, duplicates, bad country codes, negative
balances, future-dated transactions) is intentional. It is what the validation
layer is built to catch, and what makes the reconciliation numbers in the
final report meaningful.
"""

from __future__ import annotations

import argparse
import csv
import json
import random
from datetime import date, datetime, timedelta
from pathlib import Path

from faker import Faker

fake = Faker()
Faker.seed(42)
random.seed(42)

# A small, fixed set of countries keeps the reference data realistic and lets
# us deliberately inject codes that are NOT in this set to test validation.
VALID_COUNTRIES = {
    "NL": "Netherlands",
    "DE": "Germany",
    "FR": "France",
    "GB": "United Kingdom",
    "US": "United States",
    "IN": "India",
    "SG": "Singapore",
    "HK": "Hong Kong",
}
# Codes that look plausible but should be rejected by validation.
INVALID_COUNTRIES = ["XX", "ZZ", "QQ", ""]

PRODUCT_TYPES = ["CURRENT", "SAVINGS", "TERM_DEPOSIT", "LOAN", "CREDIT_CARD"]
TXN_TYPES = ["CREDIT", "DEBIT", "FEE", "INTEREST", "REVERSAL"]
CURRENCIES = ["EUR", "USD", "GBP", "INR", "SGD"]


def _raw_dir(base: Path) -> Path:
    raw = base / "data" / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    return raw


def generate_customers(n: int) -> list[dict]:
    """Customer master records. Some rows get null emails / duplicate ids."""
    rows = []
    for i in range(n):
        cust_id = f"CUST{100000 + i}"
        country = random.choice(list(VALID_COUNTRIES.keys()))
        rows.append(
            {
                "customer_id": cust_id,
                "full_name": fake.name(),
                "email": fake.email() if random.random() > 0.04 else "",
                "country_code": country,
                "onboarded_date": fake.date_between(
                    start_date="-8y", end_date="-30d"
                ).isoformat(),
                "risk_rating": random.choice(["LOW", "MEDIUM", "HIGH"]),
            }
        )

    # Inject ~1% duplicate customer rows (same id, slightly different data) to
    # exercise the dedup logic in the silver layer.
    dupes = random.sample(rows, max(1, n // 100))
    for d in dupes:
        copy = dict(d)
        copy["email"] = fake.email()
        rows.append(copy)

    random.shuffle(rows)
    return rows


def generate_accounts(customers: list[dict]) -> list[dict]:
    """One-to-many accounts per customer. A few get negative balances."""
    rows = []
    acct_seq = 0
    seen_ids = {c["customer_id"] for c in customers}
    for cust in customers:
        if cust["customer_id"] not in seen_ids:
            continue
        for _ in range(random.randint(1, 3)):
            acct_seq += 1
            product = random.choice(PRODUCT_TYPES)
            balance = round(random.uniform(0, 250_000), 2)
            # Loans / credit cards can legitimately be negative; for deposit
            # products a negative balance is a data error we want flagged.
            if product in ("CURRENT", "SAVINGS") and random.random() < 0.02:
                balance = -balance
            rows.append(
                {
                    "account_id": f"ACC{500000 + acct_seq}",
                    "customer_id": cust["customer_id"],
                    "product_type": product,
                    "currency": random.choice(CURRENCIES),
                    "balance": balance,
                    "opened_date": fake.date_between(
                        start_date="-6y", end_date="-10d"
                    ).isoformat(),
                    "status": random.choices(
                        ["ACTIVE", "DORMANT", "CLOSED"], weights=[0.8, 0.15, 0.05]
                    )[0],
                }
            )
    return rows


def generate_transactions(accounts: list[dict], days: int, per_day: int) -> list[dict]:
    """Daily transaction feed as JSON lines. Includes future-dated noise."""
    rows = []
    active_accounts = [a for a in accounts if a["status"] != "CLOSED"]
    today = date.today()
    txn_seq = 0
    for day_offset in range(days):
        txn_date = today - timedelta(days=day_offset)
        for _ in range(per_day):
            txn_seq += 1
            acct = random.choice(active_accounts)
            amount = round(random.uniform(1, 50_000), 2)
            txn_type = random.choice(TXN_TYPES)
            # ~0.5% of transactions are dated in the future - a classic feed
            # bug the validation layer should quarantine.
            effective = txn_date
            if random.random() < 0.005:
                effective = today + timedelta(days=random.randint(1, 5))
            effective_ts = datetime.combine(
                effective,
                datetime.min.time(),
            ).replace(
                hour=random.randint(0, 23),
                minute=random.randint(0, 59),
                second=random.randint(0, 59),
            )
            # Counterparty country: ~3% get an invalid code (realistic feed
            # noise), the rest are drawn from the valid set.
            if random.random() < 0.03:
                country = random.choice(INVALID_COUNTRIES)
            else:
                country = random.choice(list(VALID_COUNTRIES.keys()))
            rows.append(
                {
                    "transaction_id": f"TXN{9_000_000 + txn_seq}",
                    "account_id": acct["account_id"],
                    "txn_type": txn_type,
                    "amount": amount if txn_type != "DEBIT" else -amount,
                    "currency": acct["currency"],
                    "txn_timestamp": effective_ts.isoformat(),
                    "counterparty_country": country,
                }
            )
    random.shuffle(rows)
    return rows


def generate_counterparty_ref() -> list[dict]:
    """Country reference table used to enrich and validate transactions."""
    return [
        {"country_code": code, "country_name": name, "region": _region(code)}
        for code, name in VALID_COUNTRIES.items()
    ]


def _region(code: str) -> str:
    europe = {"NL", "DE", "FR", "GB"}
    apac = {"IN", "SG", "HK"}
    if code in europe:
        return "EMEA"
    if code in apac:
        return "APAC"
    return "AMERICAS"


def write_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        return
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def write_jsonl(path: Path, rows: list[dict]) -> None:
    with path.open("w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic source data.")
    parser.add_argument("--customers", type=int, default=2000)
    parser.add_argument("--days", type=int, default=14)
    parser.add_argument("--txns-per-day", type=int, default=3000)
    parser.add_argument(
        "--base-dir",
        type=Path,
        default=Path(__file__).resolve().parents[2],
        help="Project root (defaults to repo root).",
    )
    args = parser.parse_args()

    raw = _raw_dir(args.base_dir)

    print(f"Generating {args.customers} customers ...")
    customers = generate_customers(args.customers)
    write_csv(raw / "core_banking_customers.csv", customers)

    print("Generating accounts ...")
    accounts = generate_accounts(customers)
    write_csv(raw / "core_banking_accounts.csv", accounts)

    print(f"Generating ~{args.days * args.txns_per_day} transactions ...")
    txns = generate_transactions(accounts, args.days, args.txns_per_day)
    write_jsonl(raw / "transactions_feed.jsonl", txns)

    print("Generating counterparty reference ...")
    ref = generate_counterparty_ref()
    write_csv(raw / "counterparty_reference.csv", ref)

    print(f"\nDone. Raw files written to {raw}")
    for p in sorted(raw.glob("*")):
        size_kb = p.stat().st_size / 1024
        print(f"  {p.name:<35} {size_kb:>9.1f} KB")


if __name__ == "__main__":
    main()

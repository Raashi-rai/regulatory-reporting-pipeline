"""Silver layer: cleansed, conformed, enriched.

Bronze is validated, the clean rows are written to silver, and the rejected
rows are written to a parallel quarantine zone. Silver is where data becomes
trustworthy: types are parsed, transactions are enriched with counterparty
region, and referential integrity is enforced by joining transactions to
accounts (an orphan transaction with no matching account is itself a data
issue and is quarantined).
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from utils import config
from validation import checks


def _read_bronze(spark: SparkSession, name: str) -> DataFrame:
    return spark.read.parquet(str(config.BRONZE_DIR / name))


def _write(df: DataFrame, zone, name: str) -> None:
    zone.mkdir(parents=True, exist_ok=True)
    df.write.mode("overwrite").parquet(str(zone / name))


def build_silver(spark: SparkSession) -> dict[str, checks.CheckResult]:
    """Validate + cleanse all entities, write silver + quarantine zones."""
    quarantine_dir = config.SILVER_DIR / "_quarantine"
    all_results: dict[str, checks.CheckResult] = {}

    # --- Reference data (no validation needed, just type it up) ---
    counterparty = _read_bronze(spark, "counterparty").select(
        "country_code", "country_name", "region"
    )
    valid_codes = [r.country_code for r in counterparty.select("country_code").collect()]
    _write(counterparty, config.SILVER_DIR, "counterparty")

    # --- Customers ---
    cust_clean, cust_bad, cust_res = checks.validate_customers(
        _read_bronze(spark, "customers")
    )
    cust_clean = (
        cust_clean.withColumn("onboarded_date", F.to_date("onboarded_date"))
        .select(
            "customer_id",
            "full_name",
            "email",
            "country_code",
            "onboarded_date",
            "risk_rating",
        )
    )
    _write(cust_clean, config.SILVER_DIR, "customers")
    _write(cust_bad, quarantine_dir, "customers")
    all_results["customers"] = cust_res[0]

    # --- Accounts ---
    acct_clean, acct_bad, acct_res = checks.validate_accounts(
        _read_bronze(spark, "accounts")
    )
    acct_clean = acct_clean.withColumn("opened_date", F.to_date("opened_date")).select(
        "account_id",
        "customer_id",
        "product_type",
        "currency",
        "balance",
        "opened_date",
        "status",
    )
    _write(acct_clean, config.SILVER_DIR, "accounts")
    _write(acct_bad, quarantine_dir, "accounts")
    all_results["accounts"] = acct_res[0]

    # --- Transactions ---
    txn_clean, txn_bad, txn_res = checks.validate_transactions(
        _read_bronze(spark, "transactions"), valid_codes
    )

    # Referential integrity: transactions must reference a known, clean account.
    known_accounts = acct_clean.select("account_id").distinct()
    txn_joined = txn_clean.join(
        F.broadcast(known_accounts), on="account_id", how="left_anti"
    )
    # left_anti gives us the orphans; route them to quarantine.
    orphans = txn_joined.withColumn(
        "_reject_reason", F.lit("orphan_account_reference")
    )
    txn_valid = txn_clean.join(F.broadcast(known_accounts), on="account_id", how="inner")

    # Enrich with counterparty region.
    txn_enriched = (
        txn_valid.join(
            F.broadcast(counterparty),
            txn_valid["counterparty_country"] == counterparty["country_code"],
            how="left",
        )
        .withColumn("txn_date", F.to_date("_txn_ts"))
        .select(
            "transaction_id",
            "account_id",
            "txn_type",
            "amount",
            txn_valid["currency"].alias("currency"),
            "txn_date",
            "counterparty_country",
            "region",
        )
    )
    _write(txn_enriched, config.SILVER_DIR, "transactions")
    _write(txn_bad, quarantine_dir, "transactions")
    _write(orphans, quarantine_dir, "transactions_orphans")

    # Fold orphan count into the transaction check result.
    orphan_count = orphans.count()
    base = txn_res[0]
    all_results["transactions"] = checks.CheckResult(
        name="transactions_validity",
        total_rows=base.total_rows,
        failed_rows=base.failed_rows + orphan_count,
    )

    return all_results

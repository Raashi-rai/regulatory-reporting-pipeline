"""Bronze layer: raw ingestion.

The bronze layer is a faithful landing zone. We read each source with an
explicit schema, attach lineage columns (which file, when ingested), and write
to Parquet without applying any business rules. Keeping bronze "as-received"
means we can always replay downstream logic from here without re-reading the
original feeds, and any bug we find later can be reproduced against exactly the
bytes we ingested.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from utils import config


def _land(df: DataFrame, source_name: str) -> DataFrame:
    """Attach standard lineage metadata to every bronze record."""
    return (
        df.withColumn("_source_system", F.lit(source_name))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )


def ingest(spark: SparkSession) -> dict[str, int]:
    """Read all raw sources and persist them to the bronze zone.

    Returns a dict of row counts per source, which the pipeline runner logs and
    the reconciliation report later compares against silver/gold counts.
    """
    counts: dict[str, int] = {}
    config.BRONZE_DIR.mkdir(parents=True, exist_ok=True)

    # --- Customers (CSV) ---
    customers = (
        spark.read.option("header", True)
        .schema(config.CUSTOMER_SCHEMA)
        .csv(str(config.RAW_DIR / "core_banking_customers.csv"))
    )
    customers = _land(customers, "core_banking")
    customers.write.mode("overwrite").parquet(str(config.BRONZE_DIR / "customers"))
    counts["customers"] = customers.count()

    # --- Accounts (CSV) ---
    accounts = (
        spark.read.option("header", True)
        .schema(config.ACCOUNT_SCHEMA)
        .csv(str(config.RAW_DIR / "core_banking_accounts.csv"))
    )
    accounts = _land(accounts, "core_banking")
    accounts.write.mode("overwrite").parquet(str(config.BRONZE_DIR / "accounts"))
    counts["accounts"] = accounts.count()

    # --- Transactions (JSON lines) ---
    transactions = spark.read.schema(config.TRANSACTION_SCHEMA).json(
        str(config.RAW_DIR / "transactions_feed.jsonl")
    )
    transactions = _land(transactions, "transactions_system")
    transactions.write.mode("overwrite").parquet(
        str(config.BRONZE_DIR / "transactions")
    )
    counts["transactions"] = transactions.count()

    # --- Counterparty reference (CSV) ---
    counterparty = (
        spark.read.option("header", True)
        .schema(config.COUNTERPARTY_SCHEMA)
        .csv(str(config.RAW_DIR / "counterparty_reference.csv"))
    )
    counterparty = _land(counterparty, "counterparty_ref")
    counterparty.write.mode("overwrite").parquet(
        str(config.BRONZE_DIR / "counterparty")
    )
    counts["counterparty"] = counterparty.count()

    return counts

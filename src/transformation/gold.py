"""Gold layer: regulatory reporting marts.

Gold holds the curated, aggregated tables a reporting team would actually file
or hand to a BI tool. The three marts here are deliberately the kind of cuts a
bank's regulatory function cares about:

  * exposure_by_country  - total transaction value by counterparty region,
                           the basis for cross-border exposure reporting.
  * balance_by_product   - aggregated balances per product type and currency.
  * daily_txn_summary    - daily transaction volumes and net flow, used for
                           operational and trend monitoring.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from utils import config


def _read_silver(spark: SparkSession, name: str) -> DataFrame:
    return spark.read.parquet(str(config.SILVER_DIR / name))


def _write_gold(df: DataFrame, name: str) -> None:
    config.GOLD_DIR.mkdir(parents=True, exist_ok=True)
    df.write.mode("overwrite").parquet(str(config.GOLD_DIR / name))


def build_gold(spark: SparkSession) -> dict[str, int]:
    """Build the three reporting marts; return row counts per mart."""
    transactions = _read_silver(spark, "transactions")
    accounts = _read_silver(spark, "accounts")
    counts: dict[str, int] = {}

    # --- Cross-border exposure by region ---
    exposure = (
        transactions.groupBy("region", "currency")
        .agg(
            F.count("*").alias("txn_count"),
            F.round(F.sum(F.abs("amount")), 2).alias("gross_exposure"),
            F.round(F.sum("amount"), 2).alias("net_flow"),
        )
        .orderBy("region", "currency")
    )
    _write_gold(exposure, "exposure_by_country")
    counts["exposure_by_country"] = exposure.count()

    # --- Balances by product and currency ---
    balances = (
        accounts.filter(F.col("status") != "CLOSED")
        .groupBy("product_type", "currency")
        .agg(
            F.count("*").alias("account_count"),
            F.round(F.sum("balance"), 2).alias("total_balance"),
            F.round(F.avg("balance"), 2).alias("avg_balance"),
        )
        .orderBy("product_type", "currency")
    )
    _write_gold(balances, "balance_by_product")
    counts["balance_by_product"] = balances.count()

    # --- Daily transaction summary ---
    daily = (
        transactions.groupBy("txn_date")
        .agg(
            F.count("*").alias("txn_count"),
            F.round(F.sum(F.abs("amount")), 2).alias("gross_value"),
            F.round(F.sum("amount"), 2).alias("net_value"),
            F.countDistinct("account_id").alias("active_accounts"),
        )
        .orderBy("txn_date")
    )
    _write_gold(daily, "daily_txn_summary")
    counts["daily_txn_summary"] = daily.count()

    return counts

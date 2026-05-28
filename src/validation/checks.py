"""Data-quality validation.

Each rule returns the input split into (clean, quarantined) DataFrames plus a
small audit record describing what was checked and how many rows failed. The
pipeline routes quarantined rows to a separate zone rather than dropping them -
in a regulated environment you must be able to show auditors *what* was excluded
and *why*, not just hand them a clean number.

The checks here mirror the kinds of issues that genuinely break banking feeds:
missing mandatory keys, duplicate primary keys, balances that violate product
rules, transactions dated in the future, and counterparty codes that don't
exist in the reference data.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from utils import config


@dataclass
class CheckResult:
    """Outcome of a single validation rule."""

    name: str
    total_rows: int
    failed_rows: int

    @property
    def passed_rows(self) -> int:
        return self.total_rows - self.failed_rows

    @property
    def pass_rate(self) -> float:
        if self.total_rows == 0:
            return 1.0
        return self.passed_rows / self.total_rows


def _flag(reason: str) -> "F.Column":
    return F.lit(reason)


def validate_customers(df: DataFrame) -> tuple[DataFrame, DataFrame, list[CheckResult]]:
    """Mandatory customer_id, valid country, dedup on customer_id."""
    total = df.count()
    results: list[CheckResult] = []

    valid_countries = list(
        {row.country_code for row in df.select("country_code").distinct().collect()}
    )
    # Country is valid if it is a two-letter, non-null, known code. We treat the
    # reference table as the source of truth, joined in the silver layer; here
    # we apply the structural check (present + 2 chars).
    bad_country = (
        F.col("country_code").isNull()
        | (F.length("country_code") != 2)
    )
    missing_id = F.col("customer_id").isNull()

    flagged = df.withColumn(
        "_reject_reason",
        F.when(missing_id, _flag("missing_customer_id"))
        .when(bad_country, _flag("invalid_country_code"))
        .otherwise(F.lit(None)),
    )

    # Deduplicate: keep the most complete row per customer_id (fewest nulls in
    # email), deterministic via a window ranking.
    completeness = F.when(F.col("email").isNotNull() & (F.col("email") != ""), 1).otherwise(0)
    w = Window.partitionBy("customer_id").orderBy(completeness.desc(), F.col("_ingested_at").desc())
    flagged = flagged.withColumn("_rn", F.row_number().over(w))
    dup_flag = F.col("_rn") > 1

    flagged = flagged.withColumn(
        "_reject_reason",
        F.when(F.col("_reject_reason").isNotNull(), F.col("_reject_reason"))
        .when(dup_flag, _flag("duplicate_customer_id"))
        .otherwise(F.lit(None)),
    ).drop("_rn")

    clean = flagged.filter(F.col("_reject_reason").isNull()).drop("_reject_reason")
    quarantine = flagged.filter(F.col("_reject_reason").isNotNull())

    failed = quarantine.count()
    results.append(CheckResult("customers_validity", total, failed))
    return clean, quarantine, results


def validate_accounts(df: DataFrame) -> tuple[DataFrame, DataFrame, list[CheckResult]]:
    """Negative balance on a deposit product is rejected."""
    total = df.count()
    bad_balance = (
        F.col("product_type").isin(*config.DEPOSIT_PRODUCTS)
        & (F.col("balance") < 0)
    )
    missing_keys = F.col("account_id").isNull() | F.col("customer_id").isNull()

    flagged = df.withColumn(
        "_reject_reason",
        F.when(missing_keys, _flag("missing_account_keys"))
        .when(bad_balance, _flag("negative_deposit_balance"))
        .otherwise(F.lit(None)),
    )
    clean = flagged.filter(F.col("_reject_reason").isNull()).drop("_reject_reason")
    quarantine = flagged.filter(F.col("_reject_reason").isNotNull())
    failed = quarantine.count()
    return clean, quarantine, [CheckResult("accounts_validity", total, failed)]


def validate_transactions(
    df: DataFrame, valid_country_codes: list[str]
) -> tuple[DataFrame, DataFrame, list[CheckResult]]:
    """Future-dated txns and unknown counterparty countries are rejected."""
    total = df.count()

    ts = F.to_timestamp("txn_timestamp")
    future_dated = ts > F.current_timestamp()
    unknown_country = ~F.col("counterparty_country").isin(*valid_country_codes)
    missing_keys = F.col("transaction_id").isNull() | F.col("account_id").isNull()

    flagged = (
        df.withColumn("_txn_ts", ts)
        .withColumn(
            "_reject_reason",
            F.when(missing_keys, _flag("missing_txn_keys"))
            .when(future_dated, _flag("future_dated_transaction"))
            .when(unknown_country, _flag("unknown_counterparty_country"))
            .otherwise(F.lit(None)),
        )
    )
    clean = flagged.filter(F.col("_reject_reason").isNull()).drop("_reject_reason")
    quarantine = flagged.filter(F.col("_reject_reason").isNotNull())
    failed = quarantine.count()
    return clean, quarantine, [CheckResult("transactions_validity", total, failed)]

"""Central configuration: filesystem layout and source schemas.

Explicit schemas matter for a regulatory pipeline. Letting Spark infer types
from a JSON/CSV feed is convenient but non-deterministic - an all-null column
one day becomes a string the next, and a downstream join silently breaks.
Pinning the schema makes ingestion reproducible and turns malformed records
into something we can route to a quarantine zone instead of crashing the job.
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)

# --- Filesystem layout (medallion architecture) ---------------------------
PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
BRONZE_DIR = PROJECT_ROOT / "data" / "bronze"
SILVER_DIR = PROJECT_ROOT / "data" / "silver"
GOLD_DIR = PROJECT_ROOT / "data" / "gold"
REPORTS_DIR = PROJECT_ROOT / "reports"

# --- Source schemas --------------------------------------------------------
CUSTOMER_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), False),
        StructField("full_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("country_code", StringType(), True),
        StructField("onboarded_date", StringType(), True),
        StructField("risk_rating", StringType(), True),
    ]
)

ACCOUNT_SCHEMA = StructType(
    [
        StructField("account_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("product_type", StringType(), True),
        StructField("currency", StringType(), True),
        StructField("balance", DoubleType(), True),
        StructField("opened_date", StringType(), True),
        StructField("status", StringType(), True),
    ]
)

TRANSACTION_SCHEMA = StructType(
    [
        StructField("transaction_id", StringType(), False),
        StructField("account_id", StringType(), False),
        StructField("txn_type", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("txn_timestamp", StringType(), True),
        StructField("counterparty_country", StringType(), True),
    ]
)

COUNTERPARTY_SCHEMA = StructType(
    [
        StructField("country_code", StringType(), False),
        StructField("country_name", StringType(), True),
        StructField("region", StringType(), True),
    ]
)

# Deposit products where a negative balance is a data-quality error.
DEPOSIT_PRODUCTS = ("CURRENT", "SAVINGS")

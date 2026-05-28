"""Tests for the validation rules.

These run against tiny in-memory DataFrames so they're fast and don't need the
generated dataset. They lock down the behaviour that matters: clean rows pass,
each category of dirty row lands in quarantine with the right reason, and the
counts add up. A SparkSession is created once per test session.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from pyspark.sql import functions as F  # noqa: E402

from utils.spark_session import get_spark  # noqa: E402
from validation import checks  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    s = get_spark(app_name="tests", shuffle_partitions=2)
    yield s
    s.stop()


def _with_lineage(df):
    return df.withColumn("_ingested_at", F.current_timestamp())


def test_customers_reject_missing_id(spark):
    df = _with_lineage(
        spark.createDataFrame(
            [
                ("CUST1", "Alice", "a@x.com", "NL"),
                (None, "Bob", "b@x.com", "DE"),
            ],
            ["customer_id", "full_name", "email", "country_code"],
        )
    )
    clean, quarantine, _ = checks.validate_customers(df)
    assert clean.count() == 1
    assert quarantine.count() == 1
    assert quarantine.first()["_reject_reason"] == "missing_customer_id"


def test_customers_reject_bad_country(spark):
    df = _with_lineage(
        spark.createDataFrame(
            [
                ("CUST1", "Alice", "a@x.com", "NL"),
                ("CUST2", "Bob", "b@x.com", "XXX"),  # 3 chars -> invalid
            ],
            ["customer_id", "full_name", "email", "country_code"],
        )
    )
    clean, quarantine, _ = checks.validate_customers(df)
    assert clean.count() == 1
    assert quarantine.first()["_reject_reason"] == "invalid_country_code"


def test_customers_dedup_keeps_one(spark):
    df = _with_lineage(
        spark.createDataFrame(
            [
                ("CUST1", "Alice", "a@x.com", "NL"),
                ("CUST1", "Alice", "", "NL"),  # duplicate, less complete
            ],
            ["customer_id", "full_name", "email", "country_code"],
        )
    )
    clean, quarantine, _ = checks.validate_customers(df)
    assert clean.count() == 1
    # The row kept should be the one with the non-empty email.
    assert clean.first()["email"] == "a@x.com"
    assert quarantine.first()["_reject_reason"] == "duplicate_customer_id"


def test_accounts_reject_negative_deposit(spark):
    df = spark.createDataFrame(
        [
            ("ACC1", "CUST1", "SAVINGS", -100.0),
            ("ACC2", "CUST1", "LOAN", -100.0),  # negative loan is fine
            ("ACC3", "CUST1", "CURRENT", 500.0),
        ],
        ["account_id", "customer_id", "product_type", "balance"],
    )
    clean, quarantine, _ = checks.validate_accounts(df)
    assert clean.count() == 2
    assert quarantine.count() == 1
    assert quarantine.first()["_reject_reason"] == "negative_deposit_balance"


def test_transactions_reject_future_and_unknown_country(spark):
    df = spark.createDataFrame(
        [
            ("T1", "ACC1", 100.0, "2020-01-01T10:00:00", "NL"),
            ("T2", "ACC1", 100.0, "2099-01-01T10:00:00", "NL"),  # future
            ("T3", "ACC1", 100.0, "2020-01-01T10:00:00", "ZZ"),  # bad country
        ],
        ["transaction_id", "account_id", "amount", "txn_timestamp", "counterparty_country"],
    )
    clean, quarantine, _ = checks.validate_transactions(df, valid_country_codes=["NL", "DE"])
    assert clean.count() == 1
    reasons = {r["_reject_reason"] for r in quarantine.collect()}
    assert reasons == {"future_dated_transaction", "unknown_counterparty_country"}


def test_check_result_pass_rate():
    res = checks.CheckResult(name="x", total_rows=100, failed_rows=10)
    assert res.passed_rows == 90
    assert res.pass_rate == 0.9

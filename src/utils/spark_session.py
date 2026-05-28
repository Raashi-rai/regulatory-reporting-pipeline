"""Spark session factory.

Centralising session creation keeps configuration consistent across every
pipeline stage and gives us one place to tune shuffle partitions, memory, and
the local master. The pipeline writes Parquet (not Delta) deliberately: Parquet
needs no external JARs, so the project clones-and-runs on any machine with a JVM
and `pip install pyspark`, with no network access required at runtime.
"""

from __future__ import annotations

from pyspark.sql import SparkSession


def get_spark(app_name: str = "regulatory-reporting", shuffle_partitions: int = 8) -> SparkSession:
    """Return a configured local SparkSession.

    Shuffle partitions are kept low (8) because this runs on a single machine
    against modest synthetic volumes; the default of 200 would create hundreds
    of tiny files and slow things down noticeably.
    """
    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.driver.memory", "2g")
        .config("spark.sql.session.timeZone", "UTC")
        # Legacy parquet datetime rebase avoids warnings on mixed-era dates.
        .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark

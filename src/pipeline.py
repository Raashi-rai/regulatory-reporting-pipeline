"""Pipeline entry point.

Runs the full medallion flow end to end: bronze ingestion -> silver validation
& enrichment -> gold reporting marts -> reconciliation report. Each stage logs
its row counts so a run is self-documenting in the console output.

Usage:
    python -m pipeline            # run everything
    python -m pipeline --stage silver   # run a single stage (for debugging)
"""

from __future__ import annotations

import argparse
import sys
import time

from ingestion import bronze
from reporting import reconciliation
from transformation import gold, silver
from utils.spark_session import get_spark


def _banner(text: str) -> None:
    print("\n" + "=" * 60)
    print(text)
    print("=" * 60)


def run(stage: str = "all") -> None:
    spark = get_spark()
    start = time.time()

    bronze_counts: dict[str, int] = {}
    validation_results = {}
    gold_counts: dict[str, int] = {}

    try:
        if stage in ("all", "bronze"):
            _banner("STAGE 1/4  BRONZE  (raw ingestion)")
            bronze_counts = bronze.ingest(spark)
            for name, c in bronze_counts.items():
                print(f"  ingested {name:<14} {c:>8} rows")

        if stage in ("all", "silver"):
            _banner("STAGE 2/4  SILVER  (validation + enrichment)")
            validation_results = silver.build_silver(spark)
            for name, res in validation_results.items():
                print(
                    f"  {name:<14} pass-rate {res.pass_rate*100:5.1f}%  "
                    f"({res.failed_rows} rejected)"
                )

        if stage in ("all", "gold"):
            _banner("STAGE 3/4  GOLD  (reporting marts)")
            gold_counts = gold.build_gold(spark)
            for name, c in gold_counts.items():
                print(f"  built {name:<24} {c:>6} rows")

        if stage == "all":
            _banner("STAGE 4/4  RECONCILIATION REPORT")
            report = reconciliation.build_report(
                spark, bronze_counts, validation_results, gold_counts
            )
            reconciliation.write_report(report)

        elapsed = time.time() - start
        _banner(f"PIPELINE COMPLETE in {elapsed:.1f}s")

    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Regulatory reporting pipeline.")
    parser.add_argument(
        "--stage",
        choices=["all", "bronze", "silver", "gold"],
        default="all",
        help="Run the full pipeline or a single stage.",
    )
    args = parser.parse_args()
    run(args.stage)


if __name__ == "__main__":
    sys.exit(main())

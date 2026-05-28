"""Reconciliation & data-quality report.

Produces a JSON + human-readable report tracing row counts from bronze through
silver to quarantine, plus the pass rate of each validation rule. This is the
artefact that proves the pipeline is trustworthy: it answers "how many records
came in, how many were rejected and why, and how many made it to the reports".
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

from pyspark.sql import SparkSession

from utils import config
from validation.checks import CheckResult


def _count_parquet(spark: SparkSession, path) -> int:
    if not path.exists():
        return 0
    try:
        return spark.read.parquet(str(path)).count()
    except Exception:
        return 0


def build_report(
    spark: SparkSession,
    bronze_counts: dict[str, int],
    validation_results: dict[str, CheckResult],
    gold_counts: dict[str, int],
) -> dict:
    quarantine_dir = config.SILVER_DIR / "_quarantine"

    entities = {}
    for entity in ("customers", "accounts", "transactions"):
        silver_count = _count_parquet(spark, config.SILVER_DIR / entity)
        quarantined = _count_parquet(spark, quarantine_dir / entity)
        if entity == "transactions":
            quarantined += _count_parquet(spark, quarantine_dir / "transactions_orphans")
        res = validation_results.get(entity)
        entities[entity] = {
            "bronze_rows": bronze_counts.get(entity, 0),
            "silver_rows": silver_count,
            "quarantined_rows": quarantined,
            "pass_rate": round(res.pass_rate, 4) if res else None,
        }

    report = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "entities": entities,
        "gold_marts": gold_counts,
    }
    return report


def write_report(report: dict) -> None:
    config.REPORTS_DIR.mkdir(parents=True, exist_ok=True)

    json_path = config.REPORTS_DIR / "reconciliation_report.json"
    with json_path.open("w") as f:
        json.dump(report, f, indent=2)

    txt_path = config.REPORTS_DIR / "reconciliation_report.txt"
    with txt_path.open("w") as f:
        f.write("REGULATORY REPORTING PIPELINE - RECONCILIATION REPORT\n")
        f.write("=" * 60 + "\n")
        f.write(f"Generated: {report['generated_at']}\n\n")

        f.write("DATA QUALITY BY ENTITY\n")
        f.write("-" * 60 + "\n")
        header = f"{'entity':<14}{'bronze':>10}{'silver':>10}{'quarantine':>12}{'pass%':>8}\n"
        f.write(header)
        for name, e in report["entities"].items():
            pr = f"{e['pass_rate']*100:.1f}" if e["pass_rate"] is not None else "n/a"
            f.write(
                f"{name:<14}{e['bronze_rows']:>10}{e['silver_rows']:>10}"
                f"{e['quarantined_rows']:>12}{pr:>8}\n"
            )

        f.write("\nGOLD MARTS (row counts)\n")
        f.write("-" * 60 + "\n")
        for name, c in report["gold_marts"].items():
            f.write(f"{name:<28}{c:>10}\n")

    print(f"\nReport written to:\n  {json_path}\n  {txt_path}")

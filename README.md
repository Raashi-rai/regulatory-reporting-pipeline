# Regulatory Reporting Data Pipeline

An end-to-end batch data pipeline that ingests multi-source banking data,
validates and cleanses it, and produces the aggregated marts a bank's
regulatory reporting function would file. Built with PySpark using a medallion
(bronze → silver → gold) architecture, and runnable on a laptop with nothing
more than Python and a JVM.

The dataset is synthetic and generated locally — no real or proprietary data is
used — but the structure, the data-quality problems, and the reporting cuts are
modelled on what a real regulatory reporting platform deals with.

## What it does

Three source systems feed the pipeline, each with its own format and its own
realistic mess:

- **Core banking** — customer master and accounts (CSV)
- **Transactions system** — a daily transaction feed (JSON lines)
- **Counterparty reference** — country / region reference data (CSV)

From there the pipeline:

1. **Bronze** — lands every source with an enforced schema and lineage columns
   (source system, ingest time, source file), making any run reproducible.
2. **Silver** — runs data-quality checks, routes bad rows to a quarantine zone
   with a reject reason, deduplicates, type-casts, enforces referential
   integrity between transactions and accounts, and enriches transactions with
   counterparty region.
3. **Gold** — builds three reporting marts: cross-border exposure by region,
   balances by product and currency, and a daily transaction summary.
4. **Reconciliation** — emits a report tracing row counts from bronze through
   silver to quarantine, with the pass rate of each validation rule.

## Data quality is the point

A regulatory pipeline lives or dies on being able to explain its numbers. Every
row that gets rejected is written to `data/silver/_quarantine/` tagged with why,
so the pipeline can always answer "how many records came in, how many were
excluded, and for what reason". The checks implemented:

| Check                          | What it catches                                  |
|--------------------------------|--------------------------------------------------|
| Missing primary key            | Customer / account / transaction with no ID      |
| Invalid country code           | Country code that isn't a known 2-letter code    |
| Duplicate customer             | Same `customer_id` ingested more than once       |
| Negative deposit balance       | A CURRENT/SAVINGS account with a balance below 0 |
| Future-dated transaction       | Transaction timestamp after the current date     |
| Unknown counterparty country   | Country not present in the reference table        |
| Orphan transaction             | Transaction referencing a non-existent account   |

Duplicate resolution keeps the most complete record per key (the row with a
populated email wins) using a deterministic window ranking, so reruns are
stable.

## Architecture

See [`docs/architecture.md`](docs/architecture.md) for the full diagram and the
reasoning behind the design choices. In short:

```
sources ──► bronze (raw + lineage) ──► silver (clean + quarantine) ──► gold (marts) ──► report
```

The lake uses Parquet rather than Delta deliberately, so the project clones and
runs anywhere with no external JAR downloads or network access. The medallion
pattern, partitioning, broadcast joins, and data-quality approach all carry over
directly to a Delta Lake / Databricks setup.

## Running it

Requirements: Python 3.9+ and a Java runtime (JDK 8, 11, 17, or 21 — PySpark
ships its own Spark, but it needs a JVM present).

```bash
# 1. install dependencies
pip install -r requirements.txt

# 2. generate the synthetic source data
python3 src/ingestion/generate_source_data.py

# 3. run the full pipeline
cd src && python3 -m pipeline
```

Or use the wrapper, which generates data on first run automatically:

```bash
./run_pipeline.sh
```

You can also run a single stage while iterating:

```bash
cd src && python3 -m pipeline --stage silver
```

The data generator is parameterised if you want a bigger or smaller run:

```bash
python3 src/ingestion/generate_source_data.py --customers 5000 --days 30 --txns-per-day 5000
```

## What a run looks like

```
============================================================
STAGE 1/4  BRONZE  (raw ingestion)
============================================================
  ingested customers          2020 rows
  ingested accounts           4043 rows
  ingested transactions      42000 rows
  ingested counterparty          8 rows
============================================================
STAGE 2/4  SILVER  (validation + enrichment)
============================================================
  customers      pass-rate  99.0%  (20 rejected)
  accounts       pass-rate  99.2%  (34 rejected)
  transactions   pass-rate  90.6%  (3946 rejected)
============================================================
STAGE 3/4  GOLD  (reporting marts)
============================================================
  built exposure_by_country          15 rows
  built balance_by_product           25 rows
  built daily_txn_summary            14 rows
============================================================
STAGE 4/4  RECONCILIATION REPORT
============================================================
```

The reconciliation report is written to `reports/` in both JSON (for tooling)
and plain text (for a human to read).

## Tests

```bash
python3 -m pytest tests/ -v
```

The tests cover each validation rule against small in-memory DataFrames — clean
rows pass, each kind of dirty row lands in quarantine with the correct reject
reason, and the dedup keeps the right record.

## Project layout

```
regulatory-reporting-pipeline/
├── src/
│   ├── ingestion/
│   │   ├── generate_source_data.py   # synthetic source generator
│   │   └── bronze.py                 # raw landing + lineage
│   ├── validation/
│   │   └── checks.py                 # data-quality rules + quarantine
│   ├── transformation/
│   │   ├── silver.py                 # cleanse, enrich, RI checks
│   │   └── gold.py                   # reporting marts
│   ├── reporting/
│   │   └── reconciliation.py         # data-quality audit report
│   ├── utils/
│   │   ├── config.py                 # paths + source schemas
│   │   └── spark_session.py          # Spark session factory
│   └── pipeline.py                   # orchestrator / entry point
├── tests/
│   └── test_validation.py
├── docs/
│   └── architecture.md
├── run_pipeline.sh
└── requirements.txt
```

## Notes and possible extensions

A few things I'd add if this were going to production rather than serving as a
reference build:

- Incremental / append processing instead of full overwrite, partitioned by
  ingest date, so each daily feed is processed independently.
- Currency normalisation to a single reporting currency using an FX rate table,
  which exposure reporting would need in reality.
- Promoting the lake to Delta Lake for ACID writes, time travel, and schema
  evolution once a cluster (or local Delta JARs) is available.
- Orchestration with Airflow so the stages run as a scheduled DAG with retries
  and alerting on a failed reconciliation.

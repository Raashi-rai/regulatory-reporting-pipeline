# Architecture

The pipeline follows a **medallion architecture** (bronze → silver → gold), a
widely used pattern for organising a data lake into progressively refined
layers. Each layer has a single, clear responsibility.

```
   SOURCE SYSTEMS                 LAKE ZONES                        CONSUMERS
   ─────────────                  ──────────                        ─────────

  ┌──────────────┐   ingest   ┌────────────┐
  │ core_banking │ ─────────► │   BRONZE   │  raw, schema-enforced,
  │  (CSV)       │            │            │  lineage-tagged copy
  └──────────────┘            └─────┬──────┘
                                    │ validate + cleanse
  ┌──────────────┐   ingest         ▼
  │ transactions │ ─────────► ┌────────────┐      ┌──────────────┐
  │  (JSONL)     │            │   SILVER   │ ───► │  QUARANTINE  │ rejected rows
  └──────────────┘            │            │      │  (+ reason)  │ + reject reason
                              └─────┬──────┘      └──────────────┘
  ┌──────────────┐   ingest         │ aggregate
  │ counterparty │ ─────────►       ▼
  │  (CSV)       │            ┌────────────┐      ┌──────────────┐
  └──────────────┘            │    GOLD    │ ───► │ reconciliation│  JSON + text
                              │  (marts)   │      │   report      │  data-quality
                              └────────────┘      └──────────────┘  audit trail
```

## Why these choices

**Explicit schemas, not inference.** Every source is read with a declared
schema. Schema inference is non-deterministic across runs and silently shifts
types when a column is all-null one day, which is unacceptable for reporting
that has to reconcile to the same numbers every time.

**Quarantine instead of drop.** Rejected rows are written to a parallel
quarantine zone tagged with a reject reason, never silently discarded. In a
regulated setting you must be able to show *what* was excluded and *why*.

**Parquet, not Delta.** Parquet needs no external JARs, so the project runs on
any machine with a JVM and `pip install pyspark` — no runtime downloads, no
network dependency. The medallion pattern, partitioning, and data-quality
concepts demonstrated here transfer directly to Delta Lake / Databricks.

**Broadcast joins for reference data.** The counterparty and account-key
lookups are small, so they're broadcast to avoid a full shuffle — the same
optimisation you'd reach for on a real cluster.

## Layers

| Layer  | Responsibility                                              |
|--------|-------------------------------------------------------------|
| Bronze | Faithful landing zone. Raw data + lineage, no business rules. |
| Silver | Validated, deduplicated, type-cast, enriched, RI-enforced.  |
| Gold   | Aggregated reporting marts ready for filing / BI.           |

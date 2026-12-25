# ADR 001 — Why Delta Lake

| Field       | Value                          |
|-------------|-------------------------------|
| **Status**  | Accepted                       |
| **Date**    | 2026-09-01                     |
| **Author**  | Mohammad Saif                  |

---

## Context

The ELT-Lakehouse project processes synthetic e-commerce data through a
**Bronze → Silver → Gold** Medallion pipeline using Apache Spark. We needed a
table format for the Silver and Gold layers that could satisfy:

1. **ACID transactions** — concurrent Spark writes must not corrupt table state.
2. **Schema enforcement** — each entity (customers, products, orders, …) has a
   strict contract; bad rows must be rejected, not silently accepted.
3. **Time-travel / audit** — quarantine re-processing requires reading a
   specific historical snapshot.
4. **Upsert / merge support** — the Silver layer deduplicates incoming rows;
   `MERGE INTO` is the cleanest way to express this.
5. **Local development** — the pipeline must run fully offline (no cloud
   object store) using a local Spark master.

---

## Decision

We use **Delta Lake** (via `delta-spark`) as the table format for the Silver
and Gold layers.

```
Bronze  → Delta tables     (ingested generated Parquet, auditable transaction log)
Silver  → Delta tables     (schema-enforced, deduplicated, quarantine output)
Gold    → Delta tables     (dbt-modeled, aggregated, business-ready)
```

---

## Alternatives Considered

| Option | Pros | Cons |
|--------|------|------|
| **Plain Parquet** | Zero dependencies, fastest reads | No ACID, no upserts, no time-travel |
| **Apache Iceberg** | Feature-rich, cloud-native | Heavier local setup; PySpark 4 integration less mature at decision time |
| **Apache Hudi** | Strong upsert story | Complex configuration; smaller community |
| **Delta Lake** ✅ | ACID, schema enforcement, `MERGE`, time-travel, first-class PySpark 4 support, active OSS community | Requires `delta-spark` dependency and `DeltaSparkSessionExtension` |

---

## Consequences

### Positive
- Schema contracts are enforced at write time — bad data is routed to quarantine
  tables automatically by the validation decorator.
- Delta transaction logs support auditable and repeatable layer writes.
- `DESCRIBE HISTORY` gives a full audit trail for every Silver/Gold table.
- The `_delta_log/` transaction log means partial writes never leave tables in
  a corrupt state.

### Negative / Trade-offs
- SparkSession must be initialised with `DeltaSparkSessionExtension` and
  `DeltaCatalog` — slightly more complex session setup.
- Delta table directories accumulate `_delta_log/` JSON files; periodic
  `VACUUM` is required in production to manage storage.
- Generated source files remain Parquet, but Bronze ingestion converts them to
  Delta tables for downstream processing.

---

## Implementation Notes

- Session configuration lives in [`config/spark_config.yaml`](../../config/spark_config.yaml).
- `DeltaSparkSessionExtension` and `io.delta.sql.DeltaSparkSessionExtension`
  are applied in the shared `create_spark_session()` helper.
- Bronze and Silver writes use the shared Delta writer with the configured
  output paths.
- Quarantine writes replace the active batch's rows while preserving other
  batches in the Delta table.

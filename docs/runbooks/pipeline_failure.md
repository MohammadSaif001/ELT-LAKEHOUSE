# Runbook — Pipeline Failure Recovery

| Field        | Value                            |
| ------------ | -------------------------------- |
| **Severity** | P1 (pipeline completely stopped) |
| **Owner**    | Mohammad Saif                    |
| **Updated**  | 2026-12-22                       |

---

## Overview

This runbook covers diagnosing and recovering from failures in the
ELT-Lakehouse batch pipeline. The `--all` action runs five sequential data
stages:

```
Pool Generation → Dataset Generation → Bronze Ingestion → Silver Processing → Gold
```

PostgreSQL publishing is separate and runs with `--publish`. A failure in a
data stage aborts the remaining stages. Add `--send-report` to send an email
summary after success or failure.

---

## Quick Triage

```bash
# Start a new full batch pipeline and send a report
uv run elt --all --send-report

# Run only a specific stage (useful for partial re-runs)
uv run elt --build-pool
uv run elt --build-dataset
uv run elt --bronze
uv run elt --silver
uv run elt --gold
uv run elt --publish
```

To resume an existing batch, pass the same `--batch-id`; already-succeeded
stages are skipped. Add `--replay` to force the selected stage to run again.
For `--bronze` and `--silver`, replay also runs downstream data stages through
Gold.

Inspect the logs while diagnosing a failure:

```bash
tail -f logs/application.log
tail -f logs/dashboard.log  # dashboard service diagnostics only
```

`logs/application.log` contains pipeline and application events used by the
dashboard for run status. Dashboard service messages are isolated in
`logs/dashboard.log` and are not part of pipeline status evaluation.

---

## Stage 1 — Pool Generation Failures

### Symptom

```
ERROR | elt_lakehouse.spark.jobs.pool_job | An error occurred during pool generation.
FileNotFoundError: Failed to open local file 'metadata/pools/customer_pool.parquet'
```

### Cause

The `metadata/pools/` directory does not exist. This happens on a **fresh
clone** or after `metadata/` is cleaned up.

### Fix

```bash
mkdir -p metadata/pools
uv run elt --build-pool
```

### Prevention

The pool job auto-creates `metadata/pools/` on startup. If the directory is
missing, it means `pool_job.py`'s directory-creation guard was bypassed. Check
[`src/elt_lakehouse/spark/jobs/pool_job.py`](../../src/elt_lakehouse/spark/jobs/pool_job.py)
for the `Path(POOLS_DIR).mkdir(parents=True, exist_ok=True)` call.

---

## Stage 2 — Dataset Generation Failures

### Symptom

```
ERROR | elt_lakehouse.spark.jobs.dataset_job | Dataset generation failed
KeyError: 'customer_id'
```

### Cause A — Pool files missing

Dataset generation loads pool Parquet files (`customer_pool.parquet`,
`product_pool.parquet`, etc.) at runtime. If Stage 1 was skipped or failed,
these files don't exist.

**Fix**: Run Stage 1 first, then retry Stage 2.

### Cause B — Pool schema mismatch

A code change altered the pool schema without re-generating the pools.

**Fix**:

```bash
rm -f metadata/pools/*.parquet
uv run elt --build-pool
uv run elt --build-dataset
```

### Cause C — Output directory missing

```
FileNotFoundError: storage/generated/
```

The dataset job creates `storage/generated/` and its batch directory. Check
filesystem permissions and available disk space; create the parent manually
only if the job cannot create it.

---

## Stage 3 — Bronze Ingestion Failures

### Symptom

```
ERROR | elt_lakehouse.ingestion.bronze.orders | Order ingestion failed
AnalysisException: cannot resolve 'seller_id' given input columns
```

### Cause A — Generated Parquet schema drift

Each Bronze ingestion module declares the expected Parquet filename. The
reader resolves it inside the active `storage/generated/<batch_id>/` directory
(or accepts a direct file path). If the generator output or filename changes,
Bronze may fail to read it; Silver contract validation may also fail if the
generated columns no longer match the JSON contract.

**Fix**:

1. Check the generator output schema:

   ```python
   import pyarrow.parquet as pq

   print(pq.read_schema(
       "storage/generated/<batch_id>/generated_orders_data.parquet"
   ))
   ```

2. Keep the generator filename, Bronze ingestion module, and Silver contract
   aligned; update the appropriate code and tests together.

### Cause B — SparkSession not shared

Bronze and Silver share a SparkSession during `--all`. When `--bronze` is run
standalone, it creates its own session.

### Cause C — Delta table already locked

```
ConcurrentAppendException: Files were added to the root of the table
```

Stop any other process writing to the same Delta table, then retry with the
same batch ID. `--bronze --replay` reruns Bronze, Silver, and Gold; use it only
when those downstream stages should also be rebuilt.

---

## Stage 4 — Silver Processing Failures

### Symptom A — Null check failure

```
ERROR | silver_job | Quarantine threshold exceeded for customers
```

This is **expected behaviour**, not a bug. More than the allowed percentage of
rows are null in a required column. Check the generated data distribution via
`config/generator_config.yaml`.

### Symptom B — Referential integrity failure (all rows quarantined)

```
WARNING | referential_integrity | 0 valid rows after integrity check: orders → customers
```

**Cause**: Incoming child rows refer to parent keys absent from both the
current input and the existing Silver table.

**Fix**: Check the batch IDs and generated parent/child data, then inspect
[`silver_job.py`](../../src/elt_lakehouse/spark/jobs/silver_job.py), which
checks incoming parent keys together with keys already in Silver.

### Symptom C — Out of memory

```
java.lang.OutOfMemoryError: GC overhead limit exceeded
```

**Fix**:

```bash
# Increase driver memory in config/spark_config.yaml
# driver_memory: 4g → 8g
# Then clear Spark's local temp directory:
rm -rf /tmp/spark-*
uv run elt --silver --batch-id <batch_id> --replay
```

## Stage 5 — Gold Build Failures

Gold is built separately after Silver completes:

```bash
uv run elt --gold
```

### Symptom — Missing Silver Delta table

The Gold job reports the Silver table paths that are missing. If Bronze data
is present but Silver is incomplete, rerun Silver and Gold for the same batch:

```bash
uv run elt --silver --batch-id <batch_id> --replay
```

If Bronze is also missing, run:

```bash
uv run elt --bronze --batch-id <batch_id> --replay
```

Replay continues through Silver and Gold.

### Symptom — dbt profile or adapter error

The Gold job creates a temporary profile automatically. Do not create or edit
`~/.dbt/profiles.yml` for this project. Run `uv sync` if the dbt-spark adapter
is unavailable, then retry the command.

### Symptom D — Delta transaction conflict

```
ConcurrentModificationException: Transaction has encountered too many conflicts
```

**Fix**: Ensure no other Spark process is writing to the same Delta tables.
Check for lingering `java` processes:

```bash
ps aux | grep java
kill <pid>  # if any stale Spark driver is found
```

---

## Full Reset (Nuclear Option)

If the pipeline state is completely corrupted:

```bash
# Remove pools and generated Bronze, Silver, and Gold data
rm -rf metadata/pools/
rm -rf storage/generated/ storage/bronze/ storage/silver/ storage/gold/

# Re-run from scratch
uv run elt --all --send-report
```

> [!WARNING]
> This deletes all Bronze and Silver Delta history. Use only in development.

---

## Checking Test Suite Health

Before investigating pipeline issues, verify the test suite passes:

```bash
uv run pytest tests/ -x -q
```

If tests fail, fix them before debugging the pipeline — a test failure usually
points directly to the broken component.

---

## Log Locations

| What                  | Where                                 |
| --------------------- | ------------------------------------- |
| Pipeline stdout       | Terminal / `--send-report` email      |
| Spark driver logs     | `spark-warehouse/` (local mode)       |
| Delta transaction log | `storage/<layer>/<table>/_delta_log/` |
| Pool files            | `metadata/pools/*.parquet`            |
| Generated data        | `storage/generated/<batch_id>/*.parquet` |

# Spark jobs and transformations

This package implements Spark execution for dataset generation, Bronze
ingestion, Silver processing, quality checks, and Gold model preparation.

## Package map

| Module | Responsibility |
| --- | --- |
| `jobs/` | Dataset, pool, Bronze, Silver, Gold, quality, and profiling jobs |
| `silver/` | Entity-specific Bronze-to-Silver transformations |
| `quality/` | Schema, null, duplicate, freshness, business-rule, and referential-integrity checks |
| `common/` | Spark sessions, paths, logging, schema loading, and shared helpers |
| `incremental/` | Watermark, CDC, and merge components; not yet wired into the main pipeline |
| `utils/` | Memory monitoring, casting, and validation utilities |

## Pipeline behavior

Use `--bronze`, `--silver`, or `--gold` to run a stage; `--all` runs pool and
dataset generation, Bronze, Silver, and Gold. PostgreSQL publishing is a
separate `--publish` action.
Bronze and Silver share a Spark session during `--all`. Bronze writes include
the active run and batch IDs. Silver merges rows by entity primary keys and
writes invalid relationship rows to `storage/silver/quarantine/`. The Gold job
registers Silver Delta tables before invoking dbt.

```bash
uv run elt --bronze
uv run elt --silver --batch-id <batch_id>
uv run elt --gold
uv run elt --all --send-report
```

Watermark-driven CDC and incremental source processing remain planned.

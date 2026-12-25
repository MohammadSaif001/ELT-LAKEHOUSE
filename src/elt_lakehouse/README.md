# ELT Lakehouse Python package

This package implements the `elt` command-line application and the reusable
logic behind its pipeline stages. The entry point is
[`elt_pipeline.py`](elt_pipeline.py); it dispatches the selected action, assigns
run/stage IDs, binds batch context, and emits lifecycle events.

## Package map

| Module | Responsibility |
| --- | --- |
| [`generators/`](generators/) | Build source-derived pools and synthetic Parquet datasets |
| [`profiling/`](profiling/) | Profile the downloaded source data |
| [`ingestion/`](ingestion/) | Read generated data and write Bronze Delta tables |
| [`spark/`](spark/) | Spark sessions, Bronze/Silver/Gold jobs, and quality checks |
| [`serving/`](serving/) | Publish Gold Delta tables to PostgreSQL |
| [`warehouse/`](warehouse/) | PostgreSQL DDL, configuration, and loader utilities |
| [`dashboard/`](dashboard/) | Read-only FastAPI monitoring application |
| [`report_sender/`](report_sender/) | Parse pipeline logs, render reports, and send email |
| [`tracking/`](tracking/) | Run/batch context, JSONL lifecycle events, IDs, and batch manifests |

## CLI actions and options

Run all commands from the repository root:

| Action | Purpose |
| --- | --- |
| `--init-data` | Download source data and build profiling metadata |
| `--init-db` | Initialize PostgreSQL roles, schema, tables, and indexes |
| `--build-pool` | Generate reusable customer, customer-location, product, and seller pools |
| `--build-dataset` | Build the synthetic batch datasets |
| `--bronze` | Run Bronze ingestion |
| `--silver` | Run Silver processing |
| `--gold` | Run the Gold dbt build |
| `--publish` | Publish Gold tables to PostgreSQL |
| `--all` | Run pool, dataset, Bronze, Silver, and Gold in dependency order; PostgreSQL publishing is separate |
| `--dashboard` | Start the monitoring dashboard |
| `--test` | Run the test suite |

Exactly one action is required. Add `--send-report` to email the pipeline
report, `--run-id <id>` to use an external run ID, or `--batch-id <id>` to
select an existing batch. Use `--replay` to force reprocessing even if that
batch already succeeded. For `--bronze` and `--silver`, replay continues
through downstream data stages up to Gold.

```bash
uv run elt --all --send-report
uv run elt --bronze --batch-id <batch_id>
uv run elt --silver --batch-id <batch_id> --replay
```

## Development notes

Shared paths and logging helpers live under `spark/common/`. Keep command
dispatch and stage ordering in `elt_pipeline.py`; put reusable stage behavior
in the corresponding package. Tracking currently writes local JSONL events and
does not provide automatic failed-stage recovery or database-backed metadata.

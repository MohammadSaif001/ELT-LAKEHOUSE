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

## Development notes

Shared paths and logging helpers live under `spark/common/`. Keep command
dispatch and stage ordering in `elt_pipeline.py`; put reusable stage behavior
in the corresponding package. Tracking currently writes local JSONL events and
does not provide automatic failed-stage recovery or database-backed metadata.

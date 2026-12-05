# Data ingestion

This package reads generated data and writes the Bronze Delta layer. It also
contains bootstrap and Kafka adapters for alternate ingestion paths.

| Module | Responsibility |
| --- | --- |
| `bronze/` | Entity-specific ingestion from batch Parquet to Bronze Delta |
| `core/` | Shared readers, Delta/PostgreSQL writers, and generic ingestion |
| `bootstrap/` | One-time source-data loading helpers |
| `kafka/` | Kafka producer/consumer and topic helpers; streaming is not wired into the main pipeline |
| `metadata/` | Ingestion metadata package |

## Run Bronze ingestion

From the repository root, use `--bronze` to ingest one batch or `--all` to run
the full pipeline. Select a generated batch with `--batch-id <id>`. Input files
are read from `storage/generated/<batch_id>/` and written to
`storage/bronze/` with batch/run metadata.

Entity registrations, contracts, paths, and enabled stages are defined in
[`metadata/entities.yaml`](../../../metadata/entities.yaml).

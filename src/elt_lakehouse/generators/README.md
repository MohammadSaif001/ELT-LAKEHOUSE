# Synthetic data generators

This package builds the pools and synthetic Olist-style records consumed by the
ELT pipeline. Generation is chunked and can use multiple worker processes.

## Generation flow

1. Build reusable customer, customer-location, product, and seller pools.
2. Generate related customer, geolocation, order, item, payment, review, product,
   and seller datasets.
3. Store the batch under `storage/generated/<batch_id>/` and write
   `_manifest.json` with the expected Parquet filenames and row counts.

Shared chunking, multiprocessing, distribution, loading, and saving logic lives
in `base/`; entity-specific builders live in their respective folders.

## Run generation

Settings are in
[`config/generator_config.yaml`](../../../config/generator_config.yaml). Run
`uv run elt --build-pool` before `uv run elt --build-dataset`, or use
`uv run elt --all` to run the data pipeline through Gold in dependency order.
PostgreSQL publishing is separate and uses `uv run elt --publish`.

```bash
uv run elt --build-pool
uv run elt --build-dataset --batch-id <batch_id>
uv run elt --build-dataset --batch-id <batch_id> --replay
```

Use `--batch-id <id>` to continue or replay an existing batch and `--replay`
to force reprocessing even when the batch already succeeded.

Generated pools and Parquet files are local runtime data and should not be
committed.

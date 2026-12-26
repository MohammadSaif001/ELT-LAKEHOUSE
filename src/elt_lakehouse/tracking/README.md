# Execution tracking

The tracking package provides local run and batch context for the CLI and data
stages. It currently writes structured lifecycle events and batch manifests;
automatic failed-stage recovery and database-backed tracking are not
implemented.

## Components and artifacts

| Component | Behavior |
| --- | --- |
| `ids.py` | Generates run, batch, and stage-execution IDs |
| `context.py` | Binds IDs to log records and appends lifecycle events |
| `manifest.py` | Stores generated Parquet files and writes a batch manifest |
| `metadata/pipeline_state/run_events.jsonl` | Append-only run/stage event log |
| `storage/generated/<batch_id>/_manifest.json` | Batch ID, creation metadata, filenames, and row counts |

## Run and replay behavior

Use `--run-id <id>` to supply an external run ID. Use `--batch-id <id>` to
select or replay a batch with a supported data action. Bronze output carries
batch metadata; Silver merges by entity keys and replaces quarantine rows for
the current batch.

```bash
uv run elt --bronze --batch-id <batch_id> --run-id <run_id>
uv run elt --silver --batch-id <batch_id> --replay
```

`--replay` bypasses the successful-stage event check in
`metadata/pipeline_state/run_events.jsonl` for the selected batch. When used
with `--bronze` or `--silver`, it reruns that stage and downstream data stages.
Without `--replay`, already succeeded stages are skipped.

These features enable batch-scoped reruns, not automatic stage resume or
overlapping-run prevention. The dashboard and email report still derive run
summaries from log text.

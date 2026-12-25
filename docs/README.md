# Project documentation

This directory holds architecture, data-model, and operational documentation
that complements the root [README](../README.md). For current behavior, prefer
the root README, the component documentation below, and the implementation in
the repository; dated plans are historical context, not specifications.

## Recommended reading order

1. [Project README](../README.md) — architecture, setup, CLI actions, and
   current status.
2. [Configuration](../config/README.md), [contracts](../contracts/README.md),
   and [metadata](../metadata/README.md) — runtime settings, data interfaces,
   and the entity-manifest reference.
3. [Gold dbt project](../dbt_gold/README.md) and [Gold catalog](catalog.md) —
   model execution, grains, keys, and columns.
4. Read the relevant [package README](../src/elt_lakehouse/README.md), then
   follow the pipeline path: profiling → generators → tracking → ingestion →
   Spark → Gold serving / warehouse. Dashboard, report-sender, and scripts
   documentation describe supporting components.
5. [Architecture diagrams](architecture/) and the [ADRs](adr/) — decisions
   and rationale. ADR 002 is proposed; Kafka is not part of the current
   pipeline.
6. [Pipeline failure runbook](runbooks/pipeline_failure.md), then the
   [Kafka recovery draft](runbooks/kafka_recovery.md) only for future design
   reference.
7. [Test guide](../tests/README.md) — test groups and validation commands.
8. [Plans](plans/) — dated proposals and status snapshots; check the current
   README and code before applying any recommendation.

The current local execution-tracking implementation is documented in
[`src/elt_lakehouse/tracking/README.md`](../src/elt_lakehouse/tracking/README.md).

## CLI flag reference

The `elt` command requires one action flag:

| Flag | Action |
| --- | --- |
| `--init-data` | Build source profiling metadata |
| `--init-db` | Initialize PostgreSQL |
| `--build-pool` | Build generation pools |
| `--build-dataset` | Build generated datasets |
| `--bronze` | Run Bronze ingestion |
| `--silver` | Run Silver processing |
| `--gold` | Run the Gold dbt build |
| `--publish` | Publish Gold tables to PostgreSQL |
| `--all` | Run through Gold; PostgreSQL publishing is a separate action |
| `--dashboard` | Start the monitoring dashboard |
| `--test` | Run the test suite |

Optional flags are `--send-report`, `--run-id <id>`, `--batch-id <id>`, and
`--replay`. On `--bronze` and `--silver`, replay reruns the selected stage and
downstream data stages.

Update the relevant architecture decision record or runbook when a code change
alters a system dependency, operational procedure, or data contract.

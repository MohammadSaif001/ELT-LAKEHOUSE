# ELT Lakehouse

[![CI](https://github.com/MohammadSaif001/ELT-LAKEHOUSE/actions/workflows/ci.yml/badge.svg)](https://github.com/MohammadSaif001/ELT-LAKEHOUSE/actions/workflows/ci.yml)

A batch ELT pipeline that generates synthetic e-commerce data (Olist schema),
lands it in a **Bronze → Silver → Gold** Delta Lake, models the Gold layer as a
star schema with dbt, publishes it to PostgreSQL, and shows pipeline health in a
read-only dashboard with optional email reports.

**Highlights**

- **Parallel data generation.** Process-based, chunked generators stream Parquet using configurable worker processes to keep memory bounded.
- **Contract-driven Silver.** JSON schema contracts drive casting and validation. Invalid rows and referential-integrity failures go to quarantine tables instead of being dropped.
- **dbt Gold star schema.** Four facts and five dimensions with documented grains and keys, tested with dbt relationship, uniqueness, and reconciliation tests.
- **Gold to PostgreSQL.** A separate publish stage writes configured Gold tables over JDBC and verifies row counts.
- **Execution tracking and reports.** The orchestrator binds run, batch, and stage-execution IDs, appends lifecycle events, and can send text/HTML email reports.
- **Pipeline dashboard.** A read-only FastAPI view of run status, data quality, storage health, dbt results, and logs.

## Project status

| Area | Status | Notes |
| --- | --- | --- |
| Synthetic data generation | Implemented | Config-driven, parallel and chunked, for all eight datasets |
| Bronze layer | Implemented | Spark ingestion of the generated datasets into Delta tables |
| Silver layer | Implemented | Contract-based casting, validation, referential-integrity checks, quarantine tables |
| Data quality | Implemented | Null, duplicate, freshness, schema, business-rule and referential-integrity checks |
| Gold layer (dbt) | Implemented | 5 dimensions and 4 facts under `dbt_gold/`, run with `--gold` |
| PostgreSQL serving | Implemented | `--publish`; needs PostgreSQL setup and credentials (see [Serving Gold to PostgreSQL](#serving-gold-to-postgresql)) |
| Monitoring dashboard | Implemented | Read-only FastAPI dashboard; summaries are currently derived from logs |
| Email reporting | Implemented | Optional multipart text/HTML report via Gmail SMTP and `--send-report` |
| Execution tracking | In progress | Run/batch/stage IDs and lifecycle events are wired into orchestration; dashboard/report migration from log parsing remains |
| Batch-scoped replay | Partial | `--batch-id`, batch-stamped Bronze data, Silver key-based merges, and quarantine replacement |
| Automatic resume and run locking | Planned | Failed-stage resume and protection against overlapping runs are not implemented |
| Incremental processing (CDC, watermarks) | Planned | Incremental modules are not wired into the batch pipeline |
| Kafka streaming ingestion | Planned | See [ADR 002](docs/adr/002_why_kafka.md) |
| Airflow orchestration | Planned | Placeholder files under `airflow/` |
| Prometheus and Grafana | Planned | Placeholder configuration under `monitoring/` |

## Architecture

```mermaid
flowchart LR
    CFG["config/*.yaml<br/>contracts/*.json"] -.-> GEN
    GEN["Generators<br/>pools + datasets"] --> GENP[("storage/generated/<batch_id><br/>Parquet + manifest")]
    GENP --> BRZ[("Bronze<br/>Delta + batch metadata")]
    BRZ --> SLV[("Silver<br/>Delta + quarantine")]
    SLV --> GLD[("Gold<br/>dbt star schema, Delta")]
    GLD --> PG[("PostgreSQL<br/>schema gold")]
    PG --> BI["Analysts / BI tools"]
    LOGS["logs/application.log"] -.-> DASH["Pipeline dashboard<br/>FastAPI"]
    LOGS -.-> REPORT["Email report<br/>text + HTML"]
```

The CLI can run the complete pipeline or an individual action. Generated data
is grouped under `storage/generated/<batch_id>/`; each batch includes an
`_manifest.json` with table filenames and row counts. Bronze records carry the
active batch/run IDs, and Silver merges validated records by entity keys.
Batch-scoped reruns are supported; automatic failed-stage resume is not.

### Datasets

Eight related datasets: customers, geolocation, orders, order items, payments,
reviews, products and sellers. Schema contracts in [`contracts/`](contracts/)
define the expected shape of each. Runtime settings, generator distributions and
service settings live in [`config/`](config/).

### Gold data model

Gold is a star schema with shared dimensions. Full column lists, keys and
validation rules are in the [Gold catalog](docs/catalog.md).

| Table | One row per | Primary key |
| --- | --- | --- |
| `dim_date` | calendar day | `date_key` (yyyymmdd) |
| `dim_customer` | customer | `customer_key` |
| `dim_seller` | seller | `seller_key` |
| `dim_product` | product | `product_key` |
| `dim_location` | ZIP code prefix | `zip_code_prefix` |
| `fact_order_items` | order item | `order_id` + `order_item_id` |
| `fact_orders` | order | `order_id` |
| `fact_seller` | seller per purchase month | `seller_key` + `month` |
| `fact_product` | product per purchase month | `product_key` + `month` |

Surrogate keys are `xxhash64` of the business ID. Payments and reviews are
aggregated to order level before they are joined, so a multi-item order never
multiplies revenue.

## Requirements

- Python 3.11 to 3.14 (the versions tested by CI)
- Java 17 for Spark
- [`uv`](https://docs.astral.sh/uv/) for environments and dependencies
- PostgreSQL, for `--init-db` and the `--publish` action (or `--all`)

Dependencies are declared in [`pyproject.toml`](pyproject.toml) and locked in
[`uv.lock`](uv.lock).

## Quick start

```bash
git clone https://github.com/MohammadSaif001/ELT-LAKEHOUSE.git
cd ELT-LAKEHOUSE
uv sync
```

The project profiles the public Olist dataset from Kaggle. To download it and
build the profiling metadata, set up the
[Kaggle API credentials](https://www.kaggle.com/docs/api), then run:

```bash
uv run elt --init-data
```

The setup step reuses a complete local dataset. Raw CSV files and generated
profiles are local artifacts and are excluded from Git.

### CLI commands

| Command | What it does | Output |
| --- | --- | --- |
| `uv run elt --init-data` | Downloads the source dataset and builds profiling metadata | `data/raw/`, `data/profiling/` |
| `uv run elt --init-db` | Creates or updates PostgreSQL roles, schema, tables, and indexes | PostgreSQL schema `gold` |
| `uv run elt --all` | Runs `pool → dataset → bronze → silver → gold → publish` | All layers and PostgreSQL `gold` |
| `uv run elt --build-pool` | Generates customer, product, and seller pools | `metadata/pools/` |
| `uv run elt --build-dataset` | Generates related Parquet datasets | `storage/generated/<batch_id>/` |
| `uv run elt --bronze` | Ingests the selected batch into Bronze Delta | `storage/bronze/` |
| `uv run elt --silver` | Validates and merges batch records; quarantines invalid rows | `storage/silver/` |
| `uv run elt --gold` | Builds and tests the dbt Gold models | `storage/gold/` |
| `uv run elt --publish` | Publishes Gold tables to PostgreSQL | PostgreSQL schema `gold` |
| `uv run elt --dashboard` | Starts the dashboard at <http://127.0.0.1:5000> | |
| `uv run elt --test` | Runs the pytest suite | |

#### `elt` options

| Option | Purpose |
| --- | --- |
| `--run-id <id>` | Use an external run ID; otherwise one is generated |
| `--batch-id <id>` | Select or replay a batch for a supported data action |
| `--send-report` | Email a pipeline summary after the selected action |

The action flags are mutually exclusive. For example, prepare local source data,
initialize PostgreSQL, then execute the full pipeline with an email summary:

```bash
uv run elt --init-data
uv run elt --init-db
uv run elt --all --send-report
```

`--init-data` needs Kaggle credentials only when the complete raw dataset is
not already present locally. `--all` does not download source data and includes
PostgreSQL publishing, so profiling inputs and database credentials must be
available first. To run only through Gold without PostgreSQL, use the individual
stage actions through `--gold`.

### Default data volume

The default configuration creates pools of 1,000,000 customers, 100,000 products
and 200,000 sellers, and a dataset of 800,000 orders. Lower these values in
[`config/generator_config.yaml`](config/generator_config.yaml) when developing
on a small machine.

## Configuration

### Parallel generation

| Variable | Default | Meaning |
| --- | --- | --- |
| `GENERATOR_WORKERS` | cores minus 2, at most 8 | Worker processes. `1` runs serially |
| `GENERATOR_SEED` | random | Makes the `random` draws repeatable (generated IDs still differ) |
| `GENERATOR_START_METHOD` | `fork` on Linux and macOS | Set to `spawn` if `fork` ever hangs |

### Serving Gold to PostgreSQL

`--publish` reads the Gold Delta tables with Spark and writes them to
PostgreSQL over JDBC. Gold is not rebuilt, so a failed publish can be retried on
its own. After each table it compares the Delta and PostgreSQL row counts.

1. Configure the database as an administrator. The project provides a rerunnable
   configurator that applies `setup.sql`, `create_tables.sql`, and
   `create_indexes.sql` in one transaction:

   ```bash
   uv run elt --init-db
   ```

   The direct equivalent is
   `uv run python -m elt_lakehouse.warehouse.postgres.configure`.

   The configurator uses these environment variables:

| Variable | Default | Meaning |
| --- | --- | --- |
| `POSTGRES_HOSTNAME` | none | PostgreSQL host used by the configurator |
| `POSTGRES_PORT` | `5432` | Database port |
| `POSTGRES_DATABASE` | none | Database name used by the configurator |
| `POSTGRES_USER` | none | Administrator capable of creating roles and schemas |
| `POSTGRES_PASSWORD` | none, required | Administrator password |

   The SQL files can also be applied manually by a database administrator.
2. Set the `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`,
   and `POSTGRES_PASSWORD` variables used by the Spark JDBC serving stage.
3. Run `uv run elt --publish`.

Table names, the schema and JDBC settings are in
[`config/postgress_config.yaml`](config/postgress_config.yaml). Missing tables
are created by Spark when `create_missing_tables` is `true`; those tables have no
keys or indexes. Keep it `false` and run the SQL files for a production-style
setup.

### Email reporting

Add `--send-report` to any action to email a multipart plain-text and HTML
summary. The subject includes the report status. Reports are assembled from the
latest activity in `logs/application.log`; the sender uses Gmail SMTP with
STARTTLS.

Set these variables in the environment or a local `.env` file:

| Variable | Purpose |
| --- | --- |
| `EMAIL_ADDRESS` | Sender Gmail address |
| `EMAIL_PASSWORD` | Gmail app password |
| `RECIPIENT_EMAIL` | Report recipient |

Do not commit `.env` files or email credentials. If the variables are missing,
email delivery is skipped and a warning is logged.

### Logs

Pipeline records go to `logs/application.log`; run, batch and execution IDs are
included in log context. Lifecycle events are appended to
`metadata/pipeline_state/run_events.jsonl`. Dashboard records go to
`logs/dashboard.log` and do not mix into the pipeline log. Rows that fail Silver
referential-integrity checks are written to `storage/silver/quarantine/`.

## Testing

```bash
uv run pytest
```

CI runs an import smoke test and the full suite on Python 3.11 to 3.14.

- [`tests/unit/`](tests/unit/): generators, parallel chunking, configuration, dashboard parsing, PostgreSQL DDL and serving
- [`tests/data_quality/`](tests/data_quality/): data-quality and business rules
- [`tests/integration/`](tests/integration/): Bronze to Silver to Gold paths (need Spark)

The PostgreSQL DDL tests parse the SQL as real PostgreSQL and compare every
table's columns with the dbt models, so the two cannot drift apart.

## Repository layout

```text
config/       Runtime, generator, Spark and PostgreSQL configuration
contracts/    JSON schema contracts and schema utilities
src/elt_lakehouse/dashboard/
              Read-only FastAPI monitoring dashboard
dbt_gold/     dbt Gold models, sources and tests
docs/         Gold catalog, architecture, ADRs, runbooks
src/          Generators, ingestion, Spark jobs, quality checks, serving, tracking
tests/        Unit, data-quality and integration tests
storage/      Generated data and Bronze, Silver and Gold output (local)
airflow/      Placeholder DAG files (planned)
docker/       Local infrastructure configuration
monitoring/   Placeholder Prometheus and Grafana files (planned)
```

## Documentation

- [Gold layer catalog](docs/catalog.md): grains, keys, sources and columns
- [Architecture diagrams](docs/architecture/)
- [Architecture decision records](docs/adr/): why Delta Lake, Kafka and dbt
- [Runbook: pipeline failure](docs/runbooks/pipeline_failure.md)
- [Execution tracking implementation](src/elt_lakehouse/tracking/README.md)
- [Execution tracking design guide](visual/ELT-Execution-Tracking.md)

## Roadmap

1. **Event-driven dashboard and reporting.** Read structured `RUN_*` and
   `STAGE_*` events directly instead of matching log messages.
2. **Automatic recovery and concurrency control.** Skip completed work, resume
   failed runs at the failed stage, and prevent overlapping runs. Current
   batch-aware replay is not automatic stage resume.
3. **Incremental processing.** Watermarks and Delta `MERGE` so new data is
   applied without a full refresh.
4. **Kafka streaming ingestion.** Producer, consumer, and a Kafka-to-Bronze job
   with replay and recovery ([runbook](docs/runbooks/kafka_recovery.md)).
5. **Airflow orchestration** of the stages, plus **Prometheus and Grafana**
   monitoring.

## Known limitations

- Local, single-machine execution only: Spark runs in local mode.
- Generated data is synthetic and uses an Olist-style schema; it is not real customer data.
- The dashboard and email-report parser still derive run information from
  `logs/application.log`; changing a log message can affect their summaries.

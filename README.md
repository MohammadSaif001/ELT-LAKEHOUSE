# ELT Lakehouse

[CI](https://github.com/MohammadSaif001/ELT-LAKEHOUSE/actions/workflows/ci.yml)

A batch ELT pipeline that generates synthetic e-commerce data (Olist schema), lands it in a **Bronze → Silver → Gold** Delta Lake, models the Gold layer as a star schema with dbt, publishes it idempotently to PostgreSQL, and surfaces pipeline health in a read-only FastAPI dashboard with optional email reports.

## Highlights

* **Parallel data generation.** Process-based, chunked generators stream Parquet into batch-scoped directories (`storage/generated/<batch_id>/`) with an atomic `_manifest.json` using configurable worker processes to keep memory bounded.
* **Contract-driven Silver with Delta `MERGE`.** JSON schema contracts drive casting and validation. Valid records upsert into Silver Delta tables by primary key, while invalid rows and referential-integrity failures route to batch-scoped quarantine tables instead of being dropped.
* **dbt Gold star schema.** Six dimensions and four facts with documented grains, `xxhash64` surrogate keys, and deterministic tiebreakers, validated with dbt relationship, uniqueness, and revenue-reconciliation tests.
* **Repeatable PostgreSQL serving.** A standalone `--publish` stage loads Gold tables into PostgreSQL through a Spark JDBC staging table, then atomically replaces each target table's rows with `TRUNCATE` + `INSERT`, verifies row counts, and records each publish in `gold.pipeline_publish_audit`.
* **End-to-end execution tracking & replay.** Every run binds `run_id`, `batch_id`, and `execution_id` into structured logs (`ContextVar`), Delta commit `userMetadata`, and `metadata/pipeline_state/run_events.jsonl`. Completed stages skip automatically on reruns unless `--replay` is passed.
* **Pipeline dashboard & email reports.** A read-only FastAPI dashboard shows run status, data quality, storage health, dbt results, and logs, alongside optional multipart text/HTML email summaries.

## Project status

| Area | Status | Notes |
| --- | --- | --- |
| Synthetic data generation | Implemented | Config-driven, parallel, chunked, batch-scoped with `_manifest.json` |
| Bronze layer | Implemented | Spark ingestion into Delta with batch/run metadata and `replaceWhere` overwrite |
| Silver layer | Implemented | Contract casting, validation, cumulative RI checks, keyed Delta `MERGE`, and quarantine |
| Data quality | Implemented | Null, duplicate, freshness, schema, business-rule, and referential-integrity checks |
| Gold layer (dbt) | Implemented | 6 dimensions and 4 facts under `dbt_gold/`, run with `--gold` |
| PostgreSQL serving | Implemented | JDBC staging + transactional `TRUNCATE` / `INSERT` + `gold.pipeline_publish_audit` |
| Execution tracking | Implemented | `run_id`/`batch_id`/`execution_id` in logs, Delta `userMetadata`, and `run_events.jsonl` |
| Idempotency & replay | Implemented | Control-plane `STAGE_SKIPPED` gate on reruns; `--replay` forces the selected action and, for Bronze/Silver, its downstream data stages |
| Monitoring dashboard | Implemented | Read-only FastAPI dashboard (currently derives summaries from `logs/application.log`) |
| Email reporting | Implemented | Optional multipart text/HTML report via Gmail SMTP and `--send-report` |
| Kafka streaming ingestion | Planned | See [ADR 002](docs/adr/002_why_kafka.md) |
| Airflow orchestration | Planned | Placeholder DAG structure under `airflow/` |

## Architecture

```mermaid
flowchart LR
    CFG["config/*.yaml<br/>contracts/*.json"] -.-> GEN
    GEN["Generators<br/>pools + datasets"] --> GENP[("storage/generated/<batch_id><br/>Parquet + _manifest.json")]
    GENP --> BRZ[("Bronze<br/>Delta + replaceWhere")]
    BRZ --> SLV[("Silver<br/>Delta MERGE + quarantine")]
    SLV --> GLD[("Gold<br/>dbt star schema, Delta")]
    GLD --> PG[("PostgreSQL<br/>schema gold + audit")]
    PG --> BI["Analysts / BI tools"]
    EVENTS["run_events.jsonl<br/>Run/stage lifecycle events"] -.-> GEN
    EVENTS -.-> BRZ
    EVENTS -.-> SLV
    EVENTS -.-> GLD
    APPLOG["application.log<br/>Dashboard and report input"] -.-> DASH["Pipeline dashboard<br/>FastAPI"]
    APPLOG -.-> REPORT["Email report<br/>text + HTML"]
```

The CLI runs the data pipeline (`pool → dataset → bronze → silver → gold`) or an individual stage. PostgreSQL publishing is separate and runs with `--publish`; `--all` stops after Gold. Every stage is safe to re-run: Bronze replaces only the active `_batch_id` partition, Silver upserts by primary key and replaces only the active batch's quarantine rows, Gold rebuilds deterministic dbt tables with Delta `userMetadata` lineage, and PostgreSQL serving replaces target rows transactionally from a staging table. Re-running a `--batch-id` automatically skips stages that already succeeded in `run_events.jsonl` unless `--replay` is specified.

### Datasets

Eight related datasets: customers, geolocation, orders, order items, payments, reviews, products, and sellers. Schema contracts in [contracts/](contracts/) define the expected shape of each. Runtime settings, generator distributions, and service settings live in [config/](config/).

### Gold data model

Gold is a star schema with shared dimensions. Full column lists, keys, and validation rules are in the [Gold catalog](docs/catalog.md).

| Table | One row per | Primary key | Published to PostgreSQL |
| --- | --- | --- | --- |
| `dim_date` | calendar day | `date_key` (`yyyymmdd`) | Yes |
| `dim_customer` | customer | `customer_key` | Yes |
| `dim_seller` | seller | `seller_key` | Yes |
| `dim_product` | product | `product_key` | Yes |
| `dim_location` | ZIP code prefix | `zip_code_prefix` | Yes |
| `dim_review` | review | `review_id` | Delta only |
| `fact_order_items` | order item | `order_id` + `order_item_id` | Yes |
| `fact_orders` | order | `order_id` | Yes |
| `fact_seller` | seller per purchase month | `seller_key` + `month` | Yes |
| `fact_product` | product per purchase month | `product_key` + `month` | Yes |

Surrogate keys are `xxhash64` of the business ID. Payments and reviews are aggregated to order level before they are joined, so a multi-item order never multiplies revenue.

## Requirements

* Python 3.12 (tested in CI)
* Java 17 for Spark
* [uv](https://docs.astral.sh/uv/) for environments and dependencies
* PostgreSQL, for `--init-db` and `--publish`

Dependencies are declared in [pyproject.toml](pyproject.toml) and locked in [uv.lock](uv.lock).

## Quick start

```bash
git clone https://github.com/MohammadSaif001/ELT-LAKEHOUSE.git
cd ELT-LAKEHOUSE
uv sync
```

Precomputed profiling distributions are included under `data/profiling/`. To re-download the public Olist dataset from Kaggle and rebuild those profiles, configure [Kaggle API credentials](https://www.kaggle.com/docs/api) and run:

```bash
uv run elt --init-data
```

Raw CSV files in `data/raw/` are local artifacts excluded from Git; `--init-data` reuses a complete local download when already present.

### CLI commands

| Command | What it does | Output |
| --- | --- | --- |
| `uv run elt --init-data` | Downloads source CSVs and rebuilds profiling metadata | `data/raw/`, `data/profiling/` |
| `uv run elt --init-db` | Creates or updates PostgreSQL roles, schema, tables, and indexes | PostgreSQL schema `gold` |
| `uv run elt --all` | Runs `pool → dataset → bronze → silver → gold` | Bronze, Silver, and Gold; does not publish to PostgreSQL |
| `uv run elt --build-pool` | Generates customer, customer-location, product, and seller pools | `metadata/pools/` |
| `uv run elt --build-dataset` | Generates related Parquet datasets and `_manifest.json` | `storage/generated/<batch_id>/` |
| `uv run elt --bronze` | Ingests the selected batch into Bronze Delta | `storage/bronze/` |
| `uv run elt --silver` | Validates and merges batch records; quarantines invalid rows | `storage/silver/` |
| `uv run elt --gold` | Builds and tests the dbt Gold models | `storage/gold/` |
| `uv run elt --publish` | Replaces PostgreSQL Gold table rows and logs publish audit | PostgreSQL schema `gold` |
| `uv run elt --dashboard` | Starts the dashboard at [http://127.0.0.1:5000](http://127.0.0.1:5000) |  |
| `uv run elt --test` | Runs the pytest suite |  |

#### `elt` options

| Option | Purpose |
| --- | --- |
| `--run-id <id>` | Use an external run ID (e.g., CI run ID); otherwise one is generated |
| `--batch-id <id>` | Target a specific batch for generation, ingestion, or recovery |
| `--replay` | Force re-execution for that `--batch-id`; Bronze/Silver actions also rerun downstream data stages |
| `--send-report` | Email a pipeline summary after the selected action |

Action flags are mutually exclusive. Example pipeline run through Gold with an
email summary:

```bash
uv run elt --init-data
uv run elt --init-db
uv run elt --all --send-report
```

To recover a failed batch without re-running completed stages, pass the same `--batch-id`. For a forced rerun, add `--replay`; when used with `--bronze` or `--silver`, the selected stage and downstream data stages run again:

```bash
uv run elt --silver --batch-id <batch_id> --replay
```

`uv run elt --all` runs through Gold without publishing to PostgreSQL. Publish separately with `uv run elt --publish`.

### Default data volume

The default configuration creates pools of 1,000,000 customers, 100,000 products, and 200,000 sellers, and a dataset of 800,000 orders. Lower these values in [config/generator_config.yaml](config/generator_config.yaml) when developing on a smaller machine.

## Configuration

### Parallel generation

| Variable | Default | Meaning |
| --- | --- | --- |
| `GENERATOR_WORKERS` | cores minus 2, at most 8 | Worker processes (`1` runs serially) |
| `GENERATOR_SEED` | random | Makes `random` draws repeatable (generated IDs still differ) |
| `GENERATOR_START_METHOD` | `fork` on Linux and macOS | Set to `spawn` if `fork` ever hangs |

### Serving Gold to PostgreSQL

`--publish` reads the Gold Delta tables with Spark, stages each table into a temporary `__staging` table over JDBC, then replaces the target table's rows with `TRUNCATE` + `INSERT` in a single `psycopg` transaction and drops the staging table. After each table it verifies row counts and records the run in `gold.pipeline_publish_audit`. Gold is not rebuilt, so a failed publish can be retried independently.

1. Initialize the database as an administrator. The idempotent configurator creates or rotates application login roles and applies the schema, tables, indexes, and grants:

   ```bash
   uv run elt --init-db
   ```

   Environment variables for `--init-db`:

   | Variable | Default | Meaning |
   | --- | --- | --- |
   | `POSTGRES_HOST` | `localhost` | PostgreSQL host |
   | `POSTGRES_PORT` | `5432` | Database port |
   | `POSTGRES_DB` | `elt_lakehouse` | Database name |
   | `POSTGRES_ADMIN_USER` | none, required | Administrator capable of creating roles and schemas |
   | `POSTGRES_ADMIN_PASSWORD` | none, required | Administrator password |
   | `POSTGRES_PASSWORD` | none, required | `gold_loader` password, also rotated by `--init-db` |
   | `POSTGRES_READER_PASSWORD` | none, required for `--init-db` | `gold_reader` password, also rotated by `--init-db` |

2. Set `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, and `POSTGRES_PASSWORD` for the serving stage. `POSTGRES_USER` must be `gold_loader` (or another role granted the required Gold permissions).

`--init-db` creates or alters the `gold_loader` and `gold_reader` login roles
with the supplied passwords every time it runs. Rotate any credentials that
were previously committed by setting new `POSTGRES_PASSWORD` and
`POSTGRES_READER_PASSWORD` values, then rerun `uv run elt --init-db` with the
administrator credentials.

3. Run `uv run elt --publish`.

Table names, schema, and JDBC settings live in [config/postgress_config.yaml](config/postgress_config.yaml). Initialize with `--init-db` to create the target tables, indexes, and grants before publishing; publish fails if a configured table is missing.

### Email reporting

Add `--send-report` to any action to email a multipart plain-text and HTML summary via Gmail SMTP with STARTTLS. Set these variables in the environment or a local `.env` file:

| Variable | Purpose |
| --- | --- |
| `EMAIL_ADDRESS` | Sender Gmail address |
| `EMAIL_PASSWORD` | Gmail app password |
| `RECIPIENT_EMAIL` | Report recipient |

Do not commit `.env` files or credentials. If the variables are missing, email delivery is skipped and a warning is logged.

### Logs and state

* `logs/application.log` — pipeline logs enriched with `run_id`, `batch_id`, and `execution_id`
* `metadata/pipeline_state/run_events.jsonl` — append-only lifecycle events (`RUN_*`, `STAGE_*`, `STAGE_SKIPPED`)
* `logs/dashboard.log` — FastAPI dashboard logs (isolated from pipeline logs)
* `storage/silver/quarantine/` — rows rejected by Silver validation or referential-integrity checks

## Testing

```bash
uv run pytest
```

CI runs an import smoke test, data-quality checks, and unit tests on Python 3.12:

* [tests/unit/](tests/unit/): generators, parallel chunking, configuration, dashboard parsing, idempotency & replay (`test_idempotency.py`), PostgreSQL DDL (`test_postgres_ddl.py`), and serving (`test_postgres_serving.py`)
* [tests/data_quality/](tests/data_quality/): nulls, duplicates, business rules, statistics, and referential integrity
* [tests/integration/](tests/integration/): end-to-end Bronze-to-Silver and dataset build paths (requires Spark)

The PostgreSQL DDL tests parse the SQL with `pglast` and compare every table's columns against the dbt Gold models so the two cannot drift apart.

## Repository layout

```text
.github/workflows/  CI (ci.yml) and end-to-end pipeline (pipeline.yml) workflows
config/             Generator, dbt Gold, logging, PostgreSQL, and Spark YAML configs
contracts/          JSON schema contracts for all eight entities
data/profiling/     Precomputed statistical distributions (raw CSVs excluded from Git)
dbt_gold/           dbt Gold star-schema models (6 dims, 4 facts), sources, and tests
docs/               Gold catalog, architecture diagrams, ADRs, and runbooks
metadata/           Entity metadata and runtime pipeline state (run_events.jsonl)
src/elt_lakehouse/
  config/           YAML config loader
  contracts/        Schema utilities
  dashboard/        Read-only FastAPI monitoring dashboard
  generators/       Parallel synthetic data and entity pool generators
  ingestion/        Bronze Delta reader, writer, and ingestor
  profiling/        Source dataset statistical profilers
  report_sender/    Log parser, HTML/text renderer, and Gmail SMTP sender
  serving/          Two-phase PostgreSQL Gold publisher
  spark/            Spark session, common utilities, quality checks, Silver transforms, and stage jobs
  tracking/         ID generation, ContextVar log injection, manifest, and event log
  warehouse/        PostgreSQL DDL (setup, tables, indexes) and idempotent configurator
  elt_pipeline.py   Main CLI orchestrator (`elt`)
tests/
  unit/             Unit tests for generators, config, dashboard, idempotency, DDL, and serving
  data_quality/     Null, duplicate, business-rule, statistics, and referential-integrity tests
  integration/      Spark end-to-end dataset and Bronze-to-Silver tests
airflow/            Placeholder DAG structure (planned)
```

## Documentation

* [Documentation index](docs/README.md): recommended reading order and current documentation map
* [Gold layer catalog](docs/catalog.md): grains, keys, sources, and columns
* [Architecture diagrams](docs/architecture/)
* [Architecture decision records](docs/adr/): why Delta Lake, Kafka, and dbt
* [Runbook: pipeline failure](docs/runbooks/pipeline_failure.md)
* [Execution tracking implementation](src/elt_lakehouse/tracking/README.md)

## Roadmap

1. **Event-driven dashboard and reporting.** Read structured `RUN_*` and `STAGE_*` events from `run_events.jsonl` directly instead of parsing log text.
2. **Kafka streaming ingestion.** Producer, consumer, and Kafka-to-Bronze job with replay and recovery ([runbook](docs/runbooks/kafka_recovery.md)).
3. **Airflow orchestration.** Complete DAGs under `airflow/` to schedule and orchestrate stage runs.

## Known limitations

* Runs locally in Spark local mode (single machine).
* Data is synthetic (Olist schema), not real customer data.
* The dashboard and email-report parser still derive run summaries from `logs/application.log`; changing log message wording can affect parsed output.
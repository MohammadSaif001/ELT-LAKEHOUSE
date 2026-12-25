# Runtime configuration

This directory contains YAML settings for data generation, Spark, dbt, data
quality, logging, and service integrations. The Python loader resolves paths
from the project root through
[`config_loader.py`](../src/elt_lakehouse/config/config_loader.py).

## Configuration files

| File | Used by | Purpose |
| --- | --- | --- |
| [`generator_config.yaml`](generator_config.yaml) | Generators | Pool and dataset sizes, distributions, and worker settings |
| [`spark_config.yaml`](spark_config.yaml) | Spark jobs | Local Spark application and session configuration |
| [`gold_dbt_config.yaml`](gold_dbt_config.yaml) | Gold job | dbt project, target, schema, and Delta locations |
| [`logging_config.yaml`](logging_config.yaml) | Pipeline | Console and rotating-file logging |
| [`postgress_config.yaml`](postgress_config.yaml) | Serving | PostgreSQL schema, table order, and JDBC package/batch configuration |
| `kafka_config.yaml` | Planned Kafka integration | Producer and consumer settings |
| `airflow_config.yaml` | Planned orchestration | Airflow settings |
| `minio_config.yaml` | Planned object storage | MinIO settings |

## Secrets and validation

Do not store secrets in YAML. PostgreSQL credentials and email settings are
provided through environment variables; local `.env` files must not be
committed. Both PostgreSQL operations share `POSTGRES_HOST`, `POSTGRES_PORT`,
and `POSTGRES_DB`. Database setup uses `POSTGRES_ADMIN_USER` and
`POSTGRES_ADMIN_PASSWORD`; Gold publishing uses `POSTGRES_USER` and
`POSTGRES_PASSWORD`. `POSTGRES_READER_PASSWORD` sets or rotates the reader
login. See the root [README](../README.md) for all required values.
The pipeline workflow also requires the GitHub Actions secret
`CI_POSTGRES_ADMIN_PASSWORD` for its disposable PostgreSQL service.

## Generator volume overrides

Generator pool and dataset sizes can be overridden without editing YAML:

| Environment variable | Overrides |
| --- | --- |
| `GENERATOR_CUSTOMERS` | `pool_size.customers` |
| `GENERATOR_PRODUCTS` | `pool_size.products` |
| `GENERATOR_SELLERS` | `pool_size.sellers` |
| `GENERATOR_ORDERS` | `dataset_volume.orders` |

Values must be positive integers. For example:

```bash
GENERATOR_CUSTOMERS=10000 \
GENERATOR_PRODUCTS=1000 \
GENERATOR_SELLERS=2000 \
GENERATOR_ORDERS=2000 \
uv run elt --all
```

CI uses these overrides for small push runs. The scheduled pipeline and
full-size manual pipeline retain the values in `generator_config.yaml`.

Validate configuration changes with the focused tests before running the full
pipeline. Keep paths rooted at the project checkout and preserve the existing
configuration key names unless the consuming code is updated at the same time.

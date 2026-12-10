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
| [`dq_rules.yaml`](dq_rules.yaml) | Quality checks | Data-quality rule settings |
| [`logging_config.yaml`](logging_config.yaml) | Pipeline | Console and rotating-file logging |
| [`postgress_config.yaml`](postgress_config.yaml) | Serving/setup | PostgreSQL schema, table order, and JDBC configuration |
| `kafka_config.yaml` | Planned Kafka integration | Producer and consumer settings |
| `airflow_config.yaml` | Planned orchestration | Airflow settings |
| `minio_config.yaml` | Planned object storage | MinIO settings |

## Secrets and validation

Do not store secrets in YAML. PostgreSQL credentials and email settings are
provided through environment variables; local `.env` files must not be
committed. PostgreSQL setup uses administrator credentials, while Gold
publishing uses the JDBC connection variables documented in the root
[README](../README.md).

Validate configuration changes with the focused tests before running the full
pipeline. Keep paths rooted at the project checkout and preserve the existing
configuration key names unless the consuming code is updated at the same time.

# Tests

The test suite is grouped by scope and runtime requirements.

| Directory | Coverage | Requirements |
| --- | --- | --- |
| [`unit/`](unit/) | Generators, configuration, dashboard parsing, serving, and PostgreSQL DDL | Fast; no live PostgreSQL |
| [`data_quality/`](data_quality/) | Nulls, duplicates, referential integrity, business rules, and statistics | Test fixtures |
| [`integration/`](integration/) | Dataset generation and Bronze-to-Silver flows | Spark and local data for some tests |

## Run tests

From the repository root, run the full suite:

```bash
uv run pytest
```

While developing, select the smallest relevant test file or directory, for
example:

```bash
uv run pytest tests/unit/test_postgres_serving.py
```

PostgreSQL DDL tests parse the SQL without a live database. Serving tests mock
the Spark/JDBC boundary. Integration tests may need a configured Java/Spark
environment and local data.

The orchestrator also exposes the same suite through:

```bash
uv run elt --test
```

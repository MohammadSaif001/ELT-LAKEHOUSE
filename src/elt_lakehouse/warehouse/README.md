# Warehouse and PostgreSQL support

This package holds PostgreSQL DDL, database setup helpers, and reusable
warehouse loaders used by Gold publishing.

## Package contents

| Path | Purpose |
| --- | --- |
| `postgres/setup.sql` | Roles and schema setup |
| `postgres/create_tables.sql` | Gold table definitions |
| `postgres/create_indexes.sql` | Gold indexes |
| `postgres/grants.sql` | Post-DDL privileges for loader and reader roles |
| `postgres/configure.py` | Creates or rotates login roles and applies schema, table, index, and grant SQL |
| `loaders/` | Reusable and legacy warehouse-loading functions |

## Initialize the database

Run from the repository root with administrator credentials configured:

```bash
uv run elt --init-db
```

The equivalent module command is
`uv run python -m elt_lakehouse.warehouse.postgres.configure`. Setup creates
or rotates `gold_loader` and `gold_reader` passwords from environment variables
and is designed to be rerunnable. `--publish` is separate: Spark reads Gold Delta and
writes data over JDBC, then verifies row counts; it does not create or alter
the database schema.

See the root [README](../../../README.md#serving-gold-to-postgresql) for the
connection variables and publish procedure.

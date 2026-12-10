# Gold serving

The serving package publishes completed Gold Delta tables to PostgreSQL for
analysts and downstream applications.

## Publish Gold

First create the PostgreSQL roles, schema, tables, and indexes:

```bash
uv run elt --init-db
```

Then publish the existing Gold tables:

```bash
uv run elt --publish
```

The publisher reads `storage/gold/`, follows the configured dimension-before-
fact order, writes through Spark JDBC, and compares source and target row
counts. It does not build dbt models or create production DDL; those tasks
belong to the Gold job and `warehouse/postgres/`.

## Connections

| Action | Connection variables | Purpose |
| --- | --- | --- |
| `--init-db` | `POSTGRES_HOSTNAME`, `POSTGRES_PORT`, `POSTGRES_DATABASE`, `POSTGRES_USER`, `POSTGRES_PASSWORD` | Administrator connection for database objects |
| `--publish` | `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD` | JDBC writer connection |

Keep credentials in environment variables or a local `.env` file, never in
configuration committed to source control.

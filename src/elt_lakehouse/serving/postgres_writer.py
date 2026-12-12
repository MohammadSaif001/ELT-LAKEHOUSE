from __future__ import annotations

from pathlib import Path
from urllib.parse import urlparse

import psycopg
from psycopg import sql

from elt_lakehouse.config.config_loader import load_yaml
from elt_lakehouse.ingestion.core.reader import read_delta
from elt_lakehouse.ingestion.core.writer import _jdbc_connection, write_postgres
from elt_lakehouse.spark.common.logger import get_logger, kv, log_duration
from elt_lakehouse.spark.common.paths import GOLD_DIR
from elt_lakehouse.tracking.context import (
    bind_context,
    get_context,
    get_latest_stage_event,
)

logger = get_logger(__name__)

GOLD_PRIMARY_KEYS: dict[str, list[str]] = {
    "dim_date": ["date_key"],
    "dim_location": ["zip_code_prefix"],
    "dim_customer": ["customer_key"],
    "dim_product": ["product_key"],
    "dim_seller": ["seller_key"],
    "dim_review": ["review_id"],
    "fact_orders": ["order_id"],
    "fact_order_items": ["order_id", "order_item_id"],
    "fact_product": ["product_key", "month"],
    "fact_seller": ["seller_key", "month"],
}

AUDIT_TABLE_NAME = "pipeline_publish_audit"


def _config() -> dict:
    return load_yaml("postgress_config.yaml")


def gold_table_order(config: dict | None = None) -> list[str]:
    """Dimensions first, then facts, in the order given in the config."""
    tables = (config or _config())["tables"]
    return [*tables["dimensions"].values(), *tables["facts"].values()]


def _open_psycopg_connection() -> psycopg.Connection:
    """Open a psycopg connection using the exact same credentials as Spark JDBC."""
    url, user, password = _jdbc_connection()
    parsed = urlparse(url.removeprefix("jdbc:"))
    return psycopg.connect(
        host=parsed.hostname or "localhost",
        port=parsed.port or 5432,
        dbname=parsed.path.lstrip("/"),
        user=user,
        password=password,
    )


def _resolve_publish_batch_id() -> str:
    """Resolve active batch_id from context or latest succeeded upstream stage."""
    ctx_batch = get_context().get("batch_id")
    if ctx_batch and ctx_batch != "-":
        return ctx_batch

    for stage in ("gold", "silver", "dataset"):
        event = get_latest_stage_event(stage=stage, event_type="STAGE_SUCCEEDED")
        if isinstance(event, dict):
            batch_id = event.get("batch_id")
            if batch_id and batch_id != "-":
                bind_context(batch_id=batch_id)
                return batch_id

    return "-"


def _ensure_audit_table(conn: psycopg.Connection, schema: str) -> None:
    """Create the publish audit table if it does not already exist."""
    query = sql.SQL("""
        CREATE TABLE IF NOT EXISTS {}.{} (
            run_id TEXT NOT NULL,
            batch_id TEXT NOT NULL,
            execution_id TEXT NOT NULL,
            table_name TEXT NOT NULL,
            source_rows BIGINT NOT NULL,
            target_rows BIGINT NOT NULL,
            published_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """).format(sql.Identifier(schema), sql.Identifier(AUDIT_TABLE_NAME))

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(query)


def _prepare_staging_table(
    conn: psycopg.Connection,
    schema: str,
    table_name: str,
    staging_table: str,
) -> None:
    """Create an empty, unindexed staging table matching the target table's columns."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            sql.SQL("DROP TABLE IF EXISTS {}.{}").format(
                sql.Identifier(schema), sql.Identifier(staging_table)
            )
        )
        cur.execute(
            sql.SQL("CREATE TABLE {}.{} (LIKE {}.{} INCLUDING DEFAULTS)").format(
                sql.Identifier(schema),
                sql.Identifier(staging_table),
                sql.Identifier(schema),
                sql.Identifier(table_name),
            )
        )


def _merge_staging_into_target(
    conn: psycopg.Connection,
    schema: str,
    table_name: str,
    staging_table: str,
    columns: list[str],
    pk_cols: list[str],
    *,
    source_rows: int,
    tracking: dict[str, str],
) -> int:
    """Atomically upsert staged rows into the live table, drop staging, and log audit."""
    col_ids = sql.SQL(", ").join(sql.Identifier(c) for c in columns)
    pk_ids = sql.SQL(", ").join(sql.Identifier(c) for c in pk_cols)
    update_cols = [c for c in columns if c not in pk_cols]

    conflict_action: sql.Composable
    if update_cols:
        set_clause = sql.SQL(", ").join(
            sql.SQL("{col} = EXCLUDED.{col}").format(col=sql.Identifier(c))
            for c in update_cols
        )
        conflict_action = sql.SQL("DO UPDATE SET {}").format(set_clause)
    else:
        conflict_action = sql.SQL("DO NOTHING")

    merge_query = sql.SQL(
        "INSERT INTO {schema}.{target} ({cols}) "
        "SELECT {cols} FROM {schema}.{staging} "
        "ON CONFLICT ({pks}) {action}"
    ).format(
        schema=sql.Identifier(schema),
        target=sql.Identifier(table_name),
        staging=sql.Identifier(staging_table),
        cols=col_ids,
        pks=pk_ids,
        action=conflict_action,
    )

    count_query = sql.SQL("SELECT COUNT(*) FROM {}.{}").format(
        sql.Identifier(schema), sql.Identifier(table_name)
    )
    drop_staging_query = sql.SQL("DROP TABLE IF EXISTS {}.{}").format(
        sql.Identifier(schema), sql.Identifier(staging_table)
    )
    audit_query = sql.SQL(
        "INSERT INTO {}.{} "
        "(run_id, batch_id, execution_id, table_name, source_rows, target_rows) "
        "VALUES (%s, %s, %s, %s, %s, %s)"
    ).format(sql.Identifier(schema), sql.Identifier(AUDIT_TABLE_NAME))

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(merge_query)
        cur.execute(count_query)
        count_row = cur.fetchone()
        if count_row is None:
            raise RuntimeError("Target row count query returned no result")
        target_rows = int(count_row[0])
        cur.execute(drop_staging_query)
        cur.execute(
            audit_query,
            (
                tracking["run_id"],
                tracking["batch_id"],
                tracking["execution_id"],
                f"{schema}.{table_name}",
                source_rows,
                target_rows,
            ),
        )
    return target_rows


def postgres_row_count(spark, table_name: str, schema: str) -> int:
    url, user, password = _jdbc_connection()
    row = (
        spark.read.format("jdbc")
        .option("url", url)
        .option("user", user)
        .option("password", password)
        .option("driver", "org.postgresql.Driver")
        .option("query", f"SELECT COUNT(*) AS n FROM {schema}.{table_name}")
        .load()
        .collect()[0]
    )
    return int(row["n"])


def missing_tables(spark, tables: list[str], schema: str) -> list[str]:
    """Return the configured tables that do not exist in Postgres yet."""
    url, user, password = _jdbc_connection()
    rows = (
        spark.read.format("jdbc")
        .option("url", url)
        .option("user", user)
        .option("password", password)
        .option("driver", "org.postgresql.Driver")
        .option(
            "query",
            "SELECT tablename AS table_name FROM pg_catalog.pg_tables "
            f"WHERE schemaname = '{schema}'",
        )
        .load()
        .collect()
    )
    existing = {row["table_name"] for row in rows}
    return [table for table in tables if table not in existing]


def publish_table(
    spark,
    table_name: str,
    *,
    conn: psycopg.Connection | None = None,
    schema: str = "gold",
    gold_dir: Path = GOLD_DIR,
    batch_size: int = 10_000,
    num_partitions: int = 4,
    verify: bool = True,
) -> int:
    """Publish one Gold table via staging + atomic ON CONFLICT upsert."""
    if table_name not in GOLD_PRIMARY_KEYS:
        raise ValueError(
            f"No primary key configured in GOLD_PRIMARY_KEYS for '{table_name}'."
        )

    pk_cols = GOLD_PRIMARY_KEYS[table_name]
    staging_table = f"{table_name}__staging"
    delta_path = Path(gold_dir) / table_name

    batch_id = _resolve_publish_batch_id()
    ctx = get_context()
    tracking = {
        "run_id": ctx.get("run_id") or "-",
        "batch_id": batch_id,
        "execution_id": ctx.get("execution_id") or "-",
    }

    owns_conn = conn is None
    active_conn = conn or _open_psycopg_connection()

    try:
        if owns_conn:
            _ensure_audit_table(active_conn, schema)

        with log_duration(logger, "postgres publish", table=f"{schema}.{table_name}"):
            df = read_delta(spark, str(delta_path))
            source_rows = df.count()

            # Stage into unindexed temporary table via Spark JDBC
            _prepare_staging_table(active_conn, schema, table_name, staging_table)
            write_postgres(
                df,
                staging_table,
                mode="append",
                schema=schema,
                truncate=False,
                batch_size=batch_size,
                num_partitions=num_partitions,
            )

            # Atomic upsert into live table + drop staging + record audit
            target_rows = _merge_staging_into_target(
                active_conn,
                schema,
                table_name,
                staging_table,
                df.columns,
                pk_cols,
                source_rows=source_rows,
                tracking=tracking,
            )

            if verify and target_rows < source_rows:
                raise RuntimeError(
                    f"Row count mismatch for {schema}.{table_name}: "
                    f"delta={source_rows} postgres={target_rows}"
                )

            logger.info(
                "Postgres table published: %s",
                kv(
                    table=f"{schema}.{table_name}",
                    source_rows=source_rows,
                    target_rows=target_rows,
                    batch_id=batch_id,
                ),
            )
        return source_rows
    finally:
        if owns_conn:
            active_conn.close()


def publish_gold_tables(spark, only: list[str] | None = None) -> dict[str, int]:
    """Publish every configured Gold table (or just ``only``). Returns rows per table.

    Every table is attempted; if any fail, one error listing them is raised at
    the end, so a rerun with ``only=[...]`` can retry just the failed ones.
    """
    _resolve_publish_batch_id()
    config = _config()
    jdbc = config.get("jdbc", {})
    schema = config.get("schema", "gold")
    tables = gold_table_order(config)
    if only:
        unknown = set(only) - set(tables)
        if unknown:
            raise ValueError(f"Unknown Gold tables: {sorted(unknown)}")
        tables = [t for t in tables if t in only]

    # Spark would silently CREATE a missing table without keys, indexes or grants,
    # so fail early and tell the user to run the DDL first.
    absent = missing_tables(spark, tables, schema)
    if absent:
        raise RuntimeError(
            f"Postgres tables missing in schema '{schema}': {', '.join(absent)}. "
            "Run setup.sql, create_tables.sql, and create_indexes.sql in "
            "src/elt_lakehouse/warehouse/postgres/ first."
        )

    published: dict[str, int] = {}
    failed: list[str] = []
    with _open_psycopg_connection() as conn:
        _ensure_audit_table(conn, schema)
        with log_duration(logger, "postgres gold publish", tables=len(tables)):
            for table in tables:
                try:
                    published[table] = publish_table(
                        spark,
                        table,
                        conn=conn,
                        schema=schema,
                        batch_size=jdbc.get("batch_size", 10_000),
                        num_partitions=jdbc.get("num_partitions", 4),
                    )
                except Exception:
                    logger.exception(
                        "Postgres publish failed: table=%s.%s", schema, table
                    )
                    failed.append(table)

    if failed:
        raise RuntimeError(f"Postgres publish failed for: {', '.join(failed)}")
    return published

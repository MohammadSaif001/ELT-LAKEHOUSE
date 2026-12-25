import json
import os

import dotenv
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from elt_lakehouse.config.postgres import (
    postgres_connection_settings,
    required_postgres_env,
)
from elt_lakehouse.spark.common.logger import get_logger
from elt_lakehouse.spark.utils.memory import monitor_memory
from elt_lakehouse.tracking.context import get_context

logger = get_logger(__name__)
dotenv.load_dotenv()  # Load environment variables from .env file

# ===============================
# Write DataFrame to Delta Lake
# ===============================
SILVER_PRIMARY_KEYS: dict[str, list[str]] = {
    "customers_silver": ["customer_id"],
    "orders_silver": ["order_id"],
    "order_items_silver": ["order_id", "order_item_id"],
    "payments_silver": ["order_id", "payment_sequential"],
    "reviews_silver": ["review_id"],
    "products_silver": ["product_id"],
    "sellers_silver": ["seller_id"],
}

SILVER_VERSION_COLUMNS: dict[str, str] = {
    "orders_silver": "order_purchase_timestamp",
    "order_items_silver": "shipping_limit_date",
    "reviews_silver": "review_answer_timestamp",
}

_DELTA_USER_METADATA_CONF = "spark.databricks.delta.commitInfo.userMetadata"


def _written_row_count(df: DataFrame, output_path: str) -> int | None:
    """Read numOutputRows from the latest Delta commit without rescanning df."""
    try:
        row = (
            DeltaTable.forPath(df.sparkSession, output_path)
            .history(1)
            .select("operationMetrics.numOutputRows")
            .first()
        )
        if row and row["numOutputRows"] is not None:
            return int(row["numOutputRows"])
    except Exception:
        logger.debug(
            "Could not read Delta commit metrics for %s", output_path, exc_info=True
        )
    return None


def upsert_silver_table(
    df: DataFrame,
    output_path: str,
    primary_keys: list[str],
    spark: SparkSession | None = None,
    version_column: str | None = None,
) -> None:
    """Upsert validated Silver rows into Delta with commit lineage and stale-write guard."""
    active_spark = spark or df.sparkSession
    ctx = get_context()
    commit_meta = json.dumps(
        {
            "run_id": ctx.get("run_id", "-"),
            "batch_id": ctx.get("batch_id", "-"),
            "execution_id": ctx.get("execution_id", "-"),
            "stage": ctx.get("stage", "silver"),
        }
    )

    if not DeltaTable.isDeltaTable(active_spark, output_path):
        (
            df.write.format("delta")
            .mode("overwrite")
            .option("userMetadata", commit_meta)
            .save(output_path)
        )
        return

    target = DeltaTable.forPath(active_spark, output_path)
    join_condition = " AND ".join(f"t.{key} = s.{key}" for key in primary_keys)

    table_name = os.path.basename(output_path.rstrip("/"))
    resolved_version_col = version_column or SILVER_VERSION_COLUMNS.get(table_name)
    update_condition: str | None = None
    if (
        resolved_version_col
        and resolved_version_col in df.columns
        and resolved_version_col in target.toDF().columns
    ):
        update_condition = (
            f"s.{resolved_version_col} >= t.{resolved_version_col} "
            f"OR t.{resolved_version_col} IS NULL"
        )

    previous_meta = active_spark.conf.get(_DELTA_USER_METADATA_CONF, None)
    active_spark.conf.set(_DELTA_USER_METADATA_CONF, commit_meta)
    try:
        merger = target.alias("t").merge(df.alias("s"), join_condition)
        if update_condition:
            merger = merger.whenMatchedUpdateAll(condition=update_condition)
        else:
            merger = merger.whenMatchedUpdateAll()
        merger.whenNotMatchedInsertAll().execute()
    finally:
        if previous_meta is None:
            active_spark.conf.unset(_DELTA_USER_METADATA_CONF)
        else:
            active_spark.conf.set(_DELTA_USER_METADATA_CONF, previous_meta)


# currently using overwrite because we are not using kafka to stream data, so we are not appending data to the delta table.
@monitor_memory
def write_delta(
    df: DataFrame, output_path: str, spark: SparkSession | None = None
) -> None:
    """Write a Spark DataFrame to Delta Lake format."""
    try:
        active_spark = spark or df.sparkSession
        ctx = get_context()
        stage = ctx.get("stage", "-")
        batch_id = ctx.get("batch_id", "-")
        run_id = ctx.get("run_id", "-")
        execution_id = ctx.get("execution_id", "-")
        target_df = df
        is_bronze = stage == "bronze"

        if is_bronze:
            target_df = (
                df.withColumn("_batch_id", F.lit(batch_id))
                .withColumn("_run_id", F.lit(run_id))
                .withColumn("_execution_id", F.lit(execution_id))
                .withColumn("_ingestion_at", F.current_timestamp())
            )

        col_count = len(df.columns)
        logger.info(
            "Writing DataFrame to Delta Lake: path=%s, mode=%s, columns=%d",
            output_path,
            "overwrite",
            col_count,
        )

        commit_meta = json.dumps(
            {
                "run_id": ctx.get("run_id", "-"),
                "batch_id": ctx.get("batch_id", "-"),
                "execution_id": ctx.get("execution_id", "-"),
            }
        )

        writer = (
            target_df.write.format("delta")
            .mode("overwrite")
            .option("mergeSchema", "true")
            .option("userMetadata", commit_meta)
        )

        if (
            is_bronze
            and batch_id != "-"
            and DeltaTable.isDeltaTable(active_spark, output_path)
        ):
            existing_df = DeltaTable.forPath(active_spark, output_path).toDF().columns
            if "_batch_id" in existing_df:
                writer = writer.option("replaceWhere", f"_batch_id = '{batch_id}'")

        writer.save(output_path)
        records = _written_row_count(target_df, output_path)

        if records is not None:
            logger.info(
                "DataFrame written to Delta Lake: path=%s, records=%d",
                output_path,
                records,
            )
        else:
            logger.info(
                "DataFrame written to Delta Lake: path=%s, columns=%d",
                output_path,
                col_count,
            )

    except Exception:
        logger.exception(
            "Failed to write DataFrame to Delta Lake: path=%s, mode=%s",
            output_path,
            "overwrite",
        )
        raise


# ==============================
# Write DataFrame to Postgres
# ==============================


def _jdbc_connection() -> tuple[str, str, str]:
    """Return (jdbc_url, user, password) from environment variables."""
    endpoint = postgres_connection_settings()
    user = required_postgres_env("POSTGRES_USER")
    password = required_postgres_env("POSTGRES_PASSWORD")
    # rewriteBatchedInserts turns batches into multi-row INSERTs (much faster).
    url = (
        f"jdbc:postgresql://{endpoint.host}:{endpoint.port}/{endpoint.database}"
        "?rewriteBatchedInserts=true"
    )
    return url, user, password


def write_postgres(
    df: DataFrame,
    table_name: str,
    mode: str = "overwrite",
    schema: str = "gold",
    truncate: bool = True,
    batch_size: int = 10_000,
    num_partitions: int = 4,
) -> None:
    """Write a Spark DataFrame to an existing Postgres table over JDBC."""
    try:
        url, user, password = _jdbc_connection()
        logger.info(
            "Writing DataFrame to Postgres: table=%s.%s mode=%s columns=%d",
            schema,
            table_name,
            mode,
            len(df.columns),
        )
        (
            df.write.format("jdbc")
            .option("url", url)
            .option("dbtable", f"{schema}.{table_name}")
            .option("user", user)
            .option("password", password)
            .option("driver", "org.postgresql.Driver")
            .option("batchsize", str(batch_size))
            .option("numPartitions", str(num_partitions))
            .option("truncate", str(truncate and mode == "overwrite").lower())
            .mode(mode)
            .save()
        )
    except Exception:
        logger.exception(
            "Failed to write DataFrame to Postgres: table=%s.%s mode=%s",
            schema,
            table_name,
            mode,
        )
        raise

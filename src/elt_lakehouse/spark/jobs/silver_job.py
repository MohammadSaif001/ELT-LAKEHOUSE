import json
from datetime import UTC, datetime

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.storagelevel import StorageLevel

from elt_lakehouse.ingestion.core.writer import (
    SILVER_PRIMARY_KEYS,
    write_delta,
    write_silver_merge,
)
from elt_lakehouse.spark.common.logger import get_logger
from elt_lakehouse.spark.common.paths import SILVER_DIR
from elt_lakehouse.spark.common.spark_session import create_spark_session
from elt_lakehouse.spark.quality.referential_integrity import (
    check_referential_integrity,
)
from elt_lakehouse.spark.silver.customers_silver import process_customers
from elt_lakehouse.spark.silver.geo_location_silver import process_geolocation
from elt_lakehouse.spark.silver.order_item_silver import process_order_items
from elt_lakehouse.spark.silver.orders_silver import process_orders
from elt_lakehouse.spark.silver.payments_silver import process_payments
from elt_lakehouse.spark.silver.product_silver import process_products
from elt_lakehouse.spark.silver.reviews_silver import process_reviews
from elt_lakehouse.spark.silver.sellers_silver import process_sellers
from elt_lakehouse.spark.utils.memory import monitor_memory
from elt_lakehouse.tracking.context import bind_context, get_context, read_events

logger = get_logger(__name__)


def _resolve_silver_batch_id() -> str | None:
    ctx_batch = get_context().get("batch_id")
    if ctx_batch and ctx_batch != "-":
        print(
            f"Resolved batch_id from and inside from the if condition context: {ctx_batch}"
        )
        return ctx_batch

    print(f"ctx batch from the outside if condition: {ctx_batch}")

    events = read_events(stage="dataset", event_type="STAGE_SUCCEEDED")
    print(f"Events read from read_events: {events}")
    if isinstance(events, dict):
        batch_id = events.get("batch_id")
        if batch_id and batch_id != "-":
            return batch_id
    print(f"batch_id: {batch_id}")
    return None


def _cumulative_parent_keys(
    spark: SparkSession,
    incoming_df: DataFrame,
    silver_table_name: str,
    key_columns: str,
) -> DataFrame:
    incoming_keys = incoming_df.select(key_columns).distinct()
    silver_path = SILVER_DIR / silver_table_name
    if DeltaTable.isDeltaTable(spark, str(silver_path)):
        existing_keys = (
            spark.read.format("delta")
            .load(str(silver_path))
            .select(key_columns)
            .distinct()
        )
        return existing_keys.unionByName(incoming_keys).distinct()
    return incoming_keys


def _write_quarantine_batch(
    spark: SparkSession,
    invalid_df: DataFrame,
    output_path: str,
    batch_id: str | None,
) -> None:
    """Write quarantined rows idempotently by replacing only the current _batch_id."""
    ctx = get_context()
    effective_batch = batch_id or "-"
    stamped = (
        invalid_df.withColumn("_batch_id", F.lit(effective_batch))
        .withColumn("_run_id", F.lit(ctx.get("run_id", "-")))
        .withColumn("_quarantined_at", F.current_timestamp())
    )
    commit_meta = json.dumps(
        {
            "run_id": ctx.get("run_id", "-"),
            "batch_id": effective_batch,
            "execution_id": ctx.get("execution_id", "-"),
            "stage": "silver_quarantine",
        }
    )
    writer = (
        stamped.write.format("delta")
        .mode("overwrite")
        .option("mergeSchema", "true")
        .option("userMetadata", commit_meta)
    )
    if effective_batch != "-" and DeltaTable.isDeltaTable(spark, output_path):
        existing_cols = DeltaTable.forPath(spark, output_path).toDF().columns
        if "_batch_id" in existing_cols:
            writer = writer.option("replaceWhere", f"_batch_id = '{effective_batch}'")
    writer.save(output_path)


@monitor_memory
def run_silver_processing(spark=None) -> None:
    """Run incremental, idempotent Silver layer processing for all datasets."""
    started_at: datetime = datetime.now(UTC)

    batch_id = _resolve_silver_batch_id()
    if batch_id:
        bind_context(batch_id=batch_id)

    own_spark = False
    if spark is None:
        spark = create_spark_session()
        own_spark = True

    logger.info("Starting silver layer processing for batch_id=%s", batch_id)
    try:
        customers_df = process_customers(spark)
        geolocation_df = process_geolocation(spark)
        orders_df = process_orders(spark)
        order_items_df = process_order_items(spark)
        payments_df = process_payments(spark)
        reviews_df = process_reviews(spark)
        products_df = process_products(spark)
        sellers_df = process_sellers(spark)

        # Build cumulative parent key sets so late-arriving child records pass RI
        customer_keys = _cumulative_parent_keys(
            spark, customers_df, "customers_silver", "customer_id"
        ).persist(StorageLevel.MEMORY_AND_DISK)
        product_keys = _cumulative_parent_keys(
            spark, products_df, "products_silver", "product_id"
        ).persist(StorageLevel.MEMORY_AND_DISK)
        seller_keys = _cumulative_parent_keys(
            spark, sellers_df, "sellers_silver", "seller_id"
        ).persist(StorageLevel.MEMORY_AND_DISK)

        orders_df, invalid_df = check_referential_integrity(
            orders_df, customer_keys, "customer_id", "customer_id"
        )
        orders_df = orders_df.persist(StorageLevel.MEMORY_AND_DISK)
        _write_quarantine_batch(
            spark,
            invalid_df,
            str(SILVER_DIR / "quarantine/orders_missing_customer"),
            batch_id,
        )

        order_keys = _cumulative_parent_keys(
            spark, orders_df, "orders_silver", "order_id"
        ).persist(StorageLevel.MEMORY_AND_DISK)

        order_items_df, invalid_df = check_referential_integrity(
            order_items_df, order_keys, "order_id", "order_id"
        )
        _write_quarantine_batch(
            spark,
            invalid_df,
            str(SILVER_DIR / "quarantine/order_items_missing_order"),
            batch_id,
        )

        order_items_df, invalid_df = check_referential_integrity(
            order_items_df, product_keys, "product_id", "product_id"
        )
        _write_quarantine_batch(
            spark,
            invalid_df,
            str(SILVER_DIR / "quarantine/order_items_missing_product"),
            batch_id,
        )

        order_items_df, invalid_df = check_referential_integrity(
            order_items_df, seller_keys, "seller_id", "seller_id"
        )
        _write_quarantine_batch(
            spark,
            invalid_df,
            str(SILVER_DIR / "quarantine/order_items_missing_seller"),
            batch_id,
        )

        payments_df, invalid_df = check_referential_integrity(
            payments_df, order_keys, "order_id", "order_id"
        )
        _write_quarantine_batch(
            spark,
            invalid_df,
            str(SILVER_DIR / "quarantine/payments_missing_order"),
            batch_id,
        )

        reviews_df, invalid_df = check_referential_integrity(
            reviews_df, order_keys, "order_id", "order_id"
        )
        _write_quarantine_batch(
            spark,
            invalid_df,
            str(SILVER_DIR / "quarantine/reviews_missing_order"),
            batch_id,
        )

        silver_outputs: dict[str, DataFrame] = {
            "customers_silver": customers_df,
            "geolocation_silver": geolocation_df,
            "orders_silver": orders_df,
            "order_items_silver": order_items_df,
            "payments_silver": payments_df,
            "reviews_silver": reviews_df,
            "products_silver": products_df,
            "sellers_silver": sellers_df,
        }
        for name, df in silver_outputs.items():
            output_path = str(SILVER_DIR / name)
            primary_keys = SILVER_PRIMARY_KEYS.get(name, [])
            if isinstance(df, DataFrame) and df.rdd.isEmpty():
                logger.warning(
                    f"Silver DataFrame for {name} is empty; skipping write to {output_path}"
                )
            if primary_keys:
                write_silver_merge(df, output_path, primary_keys)
            else:
                write_delta(df, output_path, spark=spark)

        customer_keys.unpersist()
        product_keys.unpersist()
        seller_keys.unpersist()
        order_keys.unpersist()
        orders_df.unpersist()

        duration_seconds: float = (datetime.now(UTC) - started_at).total_seconds()
        logger.info(
            "Silver layer processing completed successfully in duration_s=%.2f (batch_id=%s)",
            duration_seconds,
            batch_id,
        )
    except Exception:
        logger.exception("Silver layer processing failed for batch_id=%s", batch_id)
        raise
    finally:
        if own_spark:
            spark.stop()


if __name__ == "__main__":
    run_silver_processing()

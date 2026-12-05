from collections.abc import Callable
from datetime import UTC, datetime

from elt_lakehouse.ingestion.bronze.customers import ingest_customers
from elt_lakehouse.ingestion.bronze.geolocation import ingest_geolocation
from elt_lakehouse.ingestion.bronze.order_items import ingest_order_items
from elt_lakehouse.ingestion.bronze.orders import ingest_orders
from elt_lakehouse.ingestion.bronze.payments import ingest_payments
from elt_lakehouse.ingestion.bronze.products import ingest_products
from elt_lakehouse.ingestion.bronze.reviews import ingest_reviews
from elt_lakehouse.ingestion.bronze.sellers import ingest_sellers
from elt_lakehouse.spark.common.logger import get_logger
from elt_lakehouse.spark.common.spark_session import create_spark_session
from elt_lakehouse.spark.utils.memory import monitor_memory
from elt_lakehouse.tracking.context import bind_context, get_context


logger = get_logger(__name__)


@monitor_memory
def run_bronze_ingestion(spark=None) -> None:
    """Run all ingestion functions."""
    started_at: datetime = datetime.now(UTC)

    ctx = get_context()
    batch_id = ctx.get("batch_id")
    bind_context(batch_id=batch_id)

    own_spark = False
    if spark is None:
        spark = create_spark_session()
        own_spark = True

    logger.info("Starting bronze ingestion for batch_id=%s", batch_id)
    generators: list[tuple[str, Callable]] = [
        ("customers", ingest_customers),
        ("geolocations", ingest_geolocation),
        ("orders", ingest_orders),
        ("order items", ingest_order_items),
        ("payments", ingest_payments),
        ("reviews", ingest_reviews),
        ("sellers", ingest_sellers),
        ("products", ingest_products),
    ]
    try:
        for dataset_name, ingestion_function in generators:
            logger.info("Ingesting dataset:%s", dataset_name)
            ingestion_function(spark)

        duration_seconds: float = (datetime.now(UTC) - started_at).total_seconds()
        logger.info(
            "All ingestion functions completed successfully in duration_s=%.2f (batch_id=%s)",
            duration_seconds,
            batch_id,
        )
    except Exception:
        logger.exception("Ingestion failed.")
        raise
    finally:
        if own_spark:
            spark.stop()


def main():
    run_bronze_ingestion()


if __name__ == "__main__":
    main()

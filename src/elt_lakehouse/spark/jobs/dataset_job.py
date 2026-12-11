import shutil
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

from elt_lakehouse.generators.customers.build_customers import build_customers
from elt_lakehouse.generators.geolocation.build_geolocations import (
    build_geolocations,
)
from elt_lakehouse.generators.orders.build_orders import (
    build_order_items,
    build_orders,
)
from elt_lakehouse.generators.payments.build_payments import build_payments
from elt_lakehouse.generators.products.build_products import build_products
from elt_lakehouse.generators.reviews.build_reviews import build_reviews
from elt_lakehouse.generators.sellers.build_sellers import build_sellers
from elt_lakehouse.spark.common.logger import get_logger
from elt_lakehouse.spark.utils.memory import monitor_memory
from elt_lakehouse.tracking.context import get_context
from elt_lakehouse.tracking.ids import IDGenerator
from elt_lakehouse.tracking.manifest import (
    EXPECTED_TABLES,
    ensure_batch_dir,
    write_manifest,
)

logger = get_logger(__name__)


@monitor_memory
def run_dataset_job(output_dir: str | Path = "storage/generated") -> Path:
    start_time: datetime = datetime.now(UTC)

    ctx = get_context()
    batch_id = ctx.get("batch_id")

    if not batch_id or batch_id == "-":
        batch_id = IDGenerator.batch_id()
    run_id = ctx.get("run_id", "-")

    batch_dir = ensure_batch_dir(batch_id)

    output_path = Path(output_dir)
    output_path.mkdir(parents=True, exist_ok=True)
    logger.info(
        "Starting dataset generation. batch_id=%s output_dir=%s",
        batch_id,
        batch_dir,
    )

    generators: list[tuple[str, Callable]] = [
        ("customers", build_customers),
        ("geolocations", build_geolocations),
        ("sellers", build_sellers),
        ("products", build_products),
        ("orders", build_orders),
        ("order items", build_order_items),
        ("payments", build_payments),
        ("reviews", build_reviews),
    ]

    try:
        for dataset_name, build_function in generators:
            logger.info("Generating dataset:%s", dataset_name)
            build_function(output_path)

        for filename in EXPECTED_TABLES.values():
            src_file = output_path / filename
            dest_file = batch_dir / filename
            dest_file.parent.mkdir(parents=True, exist_ok=True)
            if src_file.is_file() and not dest_file.is_file():
                shutil.copy2(src_file, dest_file)
                src_file.unlink()

        manifest_path = write_manifest(
            batch_dir=batch_dir,
            batch_id=batch_id,
            run_id=run_id,
        )

        elapsed: float = (datetime.now(UTC) - start_time).total_seconds()
        logger.info(
            "Dataset generation completed successfully in duration_s=%.2f manifest=%s",
            elapsed,
            manifest_path,
        )
        return manifest_path
    except Exception:
        logger.exception("An error occurred during dataset generation.")
        raise


def main() -> None:
    run_dataset_job()


if __name__ == "__main__":
    main()

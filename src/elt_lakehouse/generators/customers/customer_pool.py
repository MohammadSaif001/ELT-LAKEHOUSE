from elt_lakehouse.config.config_loader import load_yaml
from elt_lakehouse.config.env import env_int_override
from elt_lakehouse.generators.base.pool_builder import build_pool
from elt_lakehouse.generators.customers.customer_generator import generate_customer
from elt_lakehouse.spark.common.logger import get_logger

logger = get_logger(__name__)

# ==========================
# Build Customers Pool
# ==========================

GEN_CONFIG = load_yaml("generator_config.yaml")
POOL_CONFIG = GEN_CONFIG.get("pool_sizes") or GEN_CONFIG.get("pool_size")


def build_customers_pool() -> int:
    """Generate and persist the configured customer pool."""
    pool_name = "customer_pool.parquet"
    customer_pool_size: int | None = None

    try:
        if POOL_CONFIG is None:
            raise ValueError("Generator config must define pool_sizes or pool_size")
        customer_pool_size = env_int_override(
            "GENERATOR_CUSTOMERS", int(POOL_CONFIG["customers"])
        )
        logger.info("Generating customer pool: size=%d", customer_pool_size)
        customers = build_pool(
            generator_function=generate_customer,
            pool_name=pool_name,
            size=customer_pool_size,
        )
        logger.info(
            "Customer pool generated successfully: file=%s, records=%d",
            pool_name,
            customers,
        )
        return customers  # row count
    except Exception:
        logger.exception(
            "Customer pool generation failed: pool=%s, size=%d",
            pool_name,
            customer_pool_size,
        )
        raise

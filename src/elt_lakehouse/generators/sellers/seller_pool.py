from elt_lakehouse.config.config_loader import load_yaml
from elt_lakehouse.config.env import env_int_override
from elt_lakehouse.generators.base.pool_builder import build_pool
from elt_lakehouse.generators.sellers.seller_generator import generate_seller
from elt_lakehouse.spark.common.logger import get_logger

# ============================
# Build Seller
# ============================

logger = get_logger(__name__)

GEN_CONFIG = load_yaml("generator_config.yaml")
POOL_CONFIG = GEN_CONFIG.get("pool_sizes") or GEN_CONFIG.get("pool_size")


def build_seller_pool() -> int:
    """Generate and persist the configured seller pool."""
    pool_name = "seller_pool.parquet"

    seller_pool_size: int | None = None

    try:
        if POOL_CONFIG is None:
            raise ValueError("Generator config must define pool_sizes or pool_size")
        seller_pool_size = env_int_override(
            "GENERATOR_SELLERS", int(POOL_CONFIG["sellers"])
        )
        logger.info("Generating seller pool: size=%d", seller_pool_size)
        sellers = build_pool(
            generator_function=generate_seller,
            pool_name=pool_name,
            size=seller_pool_size,
        )
        logger.info(
            "Seller pool generated successfully: file=%s, records=%d",
            pool_name,
            sellers,
        )
        return sellers  # row count
    except Exception:
        logger.exception(
            "Seller pool generation failed: pool=%s, size=%s",
            pool_name,
            seller_pool_size,
        )
        raise

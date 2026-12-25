from elt_lakehouse.config.config_loader import load_yaml
from elt_lakehouse.config.env import env_int_override
from elt_lakehouse.generators.base.pool_builder import build_pool
from elt_lakehouse.generators.products.product_generator import generate_product
from elt_lakehouse.spark.common.logger import get_logger

# ==========================
# Build Product Pool
# ==========================

GEN_CONFIG = load_yaml("generator_config.yaml")
POOL_CONFIG = GEN_CONFIG.get("pool_sizes") or GEN_CONFIG.get("pool_size")

logger = get_logger(__name__)


def build_product_pool() -> int:
    pool_name: str = "product_pool.parquet"
    product_pool_size: int | None = None

    try:
        if POOL_CONFIG is None:
            raise ValueError("Generator config must define pool_sizes or pool_size")
        product_pool_size = env_int_override(
            "GENERATOR_PRODUCTS", int(POOL_CONFIG["products"])
        )

        logger.info("Generating product pool : size=%d ", product_pool_size)
        products = build_pool(
            generator_function=generate_product,
            pool_name=pool_name,
            size=product_pool_size,
        )

        logger.info(
            "Product pool generated successfully: file=%s, records=%d",
            pool_name,
            products,
        )
        return products  # row count
    except Exception:
        logger.exception(
            "Product pool generation failed: pool_name=%s, size=%d",
            pool_name,
            product_pool_size,
        )
        raise

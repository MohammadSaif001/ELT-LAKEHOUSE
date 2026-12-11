from pyspark.sql import SparkSession

from elt_lakehouse.config.config_loader import load_yaml
from elt_lakehouse.ingestion.core.ingest_bronze_table import ingest_bronze_table
from elt_lakehouse.spark.common.logger import get_logger

logger = get_logger(__name__)

FILE_NAME = "generated_customers_data.parquet"
TABLE_NAME = "customers_delta"
GEN_CONFIG = load_yaml("spark_config.yaml")["spark"]["bronze"]


def ingest_customers(spark: SparkSession) -> None:
    """Ingest generated customer JSON data into a Bronze Delta table."""

    try:
        logger.info(
            "Starting customer ingestion: input_path=%s, output_path=%s",
            FILE_NAME,
            TABLE_NAME,
        )

        ingest_bronze_table(
            file_name=FILE_NAME,
            table_name=TABLE_NAME,
            spark=spark,
            mode=GEN_CONFIG["mode"],
        )

        logger.info(
            "Customer ingestion completed successfully: output_path=%s",
            TABLE_NAME,
        )

    except Exception:
        logger.exception(
            "Customer ingestion failed: input_path=%s, output_path=%s",
            FILE_NAME,
            TABLE_NAME,
        )
        raise

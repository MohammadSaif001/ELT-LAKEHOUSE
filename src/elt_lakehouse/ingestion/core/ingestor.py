from pathlib import Path
from turtle import st

from pyspark.sql import SparkSession
from elt_lakehouse.ingestion.core.reader import read_json, read_parquet
from elt_lakehouse.ingestion.core.writer import write_delta
from elt_lakehouse.spark.common.logger import get_logger
from elt_lakehouse.spark.common.paths import GENERATED_DIR, BRONZE_DIR
from elt_lakehouse.spark.utils.memory import monitor_memory
from elt_lakehouse.tracking.context import (
    get_context,
    get_latest_stage_event,
    bind_context,
)

logger = get_logger(__name__)


def _get_active_batch_id() -> str:
    ctx_batch = get_context().get("batch_id")

    if ctx_batch and ctx_batch != "-":
        return ctx_batch

    event = get_latest_stage_event(stage="dataset", event_type="STAGE_SUCCEEDED")
    if isinstance(event, dict):
        batch_id = event.get("batch_id")
        if batch_id and batch_id != "-":
            bind_context(batch_id=batch_id)
            return batch_id

    raise ValueError(
        "Could not resolve batch_id from active context or recent dataset STAGE_SUCCEEDED events."
    )


@monitor_memory
def ingest_bronze_table(
    file_name: str, table_name: str, spark: SparkSession, mode: str = "overwrite"
) -> None:
    batch_id = _get_active_batch_id()
    input_path: Path = GENERATED_DIR / batch_id / Path(file_name).name
    output_path: Path = BRONZE_DIR / table_name
    try:
        logger.info(
            "Starting ingestion: batch_id=%s input_path=%s output_path=%s mode=%s",
            batch_id,
            input_path,
            output_path,
            mode,
        )

        if input_path.suffix == ".parquet":
            df = read_parquet(spark, str(input_path))
        elif input_path.with_suffix(".parquet").is_file():
            df = read_parquet(spark, str(input_path.with_suffix(".parquet")))
        else:
            df = read_json(spark, str(input_path))

        write_delta(df=df, output_path=str(output_path), spark=spark)
        logger.info(
            "Ingestion completed successfully: output_path=%s",
            output_path,
        )
    except Exception:
        logger.exception(
            "Error occurred while ingesting data: input_path=%s, output_path=%s",
            input_path,
            output_path,
        )
        raise

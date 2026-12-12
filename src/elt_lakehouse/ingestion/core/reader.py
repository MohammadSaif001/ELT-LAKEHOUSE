import logging
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from elt_lakehouse.spark.common.logger import get_logger
from elt_lakehouse.spark.common.paths import GENERATED_DIR
from elt_lakehouse.spark.utils.memory import monitor_memory
from elt_lakehouse.tracking.context import get_context, get_latest_stage_event

logger = get_logger(__name__)


# ===============================
# Read Parquet into DataFrame
# ===============================


def resolve_batch_id() -> str | None:
    ctx_batch = get_context().get("batch_id")
    if ctx_batch and ctx_batch != "-":
        return ctx_batch
    events = get_latest_stage_event(stage="dataset", event_type="STAGE_SUCCEEDED")
    if not isinstance(events, dict):
        raise TypeError(f"Expected dict, got {type(events).__name__}")
    if isinstance(events, dict):
        batch_id = events.get("batch_id")
        if batch_id and batch_id != "-":
            return batch_id
    return None


def resolve_parquet_path(input_path: str) -> Path:
    raw = Path(input_path)
    if raw.is_file():
        return raw
    batch_id = resolve_batch_id()
    if batch_id:
        batch_candidate = GENERATED_DIR / batch_id / raw.name
        if batch_candidate.is_file():
            return batch_candidate
    raise FileNotFoundError(
        f"Parquet file not found at '{raw}' or under batch_id='{batch_id}' "
        f"(checked '{GENERATED_DIR / (batch_id or '') / raw.name}')"
    )


@monitor_memory
def read_parquet(spark: SparkSession, input_path: str) -> DataFrame:
    """Read a Parquet file into a Spark DataFrame."""
    try:
        resolved_path = resolve_parquet_path(input_path)
        logger.info("Reading Parquet into DataFrame: file=%s", resolved_path)

        df = spark.read.parquet(str(resolved_path))

        logger.info(
            "DataFrame created: path=%s, columns=%d",
            resolved_path,
            len(df.columns),
        )
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug(
                "DataFrame row count: path=%s, rows=%d",
                resolved_path,
                df.count(),
            )

        return df

    except Exception:
        logger.exception("Failed to read Parquet into DataFrame: path=%s", input_path)
        raise


# ===============================
# Read JSON into DataFrame
# ===============================
@monitor_memory
def read_json(spark: SparkSession, input_path: str) -> DataFrame:
    """Read a JSON file into a Spark DataFrame, delegating to Parquet if available."""
    try:
        from pathlib import Path

        path_obj = Path(input_path)
        if path_obj.suffix == ".parquet":
            return read_parquet(spark, input_path)

        parquet_alt = path_obj.with_suffix(".parquet")
        if not path_obj.exists() and parquet_alt.exists():
            return read_parquet(spark, str(parquet_alt))

        logger.info("Reading JSON into DataFrame: path=%s", input_path)

        df = spark.read.option("multiLine", "true").json(input_path)

        logger.info(
            "DataFrame created: path=%s, columns=%d",
            input_path,
            len(df.columns),
        )

        # this triggers a Spark job.
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug(
                "DataFrame row count: path=%s, rows=%d",
                input_path,
                df.count(),
            )

        return df

    except Exception:
        logger.exception("Failed to read JSON into DataFrame: path=%s", input_path)
        raise


# ===============================
# Read Delta into DataFrame
# ===============================


def read_delta(spark: SparkSession, input_path: str) -> DataFrame:
    try:
        logger.info("Reading Delta into DataFrame: path=%s", input_path)

        df = spark.read.format("delta").load(input_path)

        logger.info(
            "DataFrame created: path=%s, columns=%d",
            input_path,
            len(df.columns),
        )

        if logger.isEnabledFor(logging.DEBUG):
            logger.debug(
                "DataFrame row count: path=%s, rows=%d",
                input_path,
                df.count(),
            )

        return df
    except Exception:
        logger.exception("Failed to read Delta into DataFrame: path=%s", input_path)
        raise

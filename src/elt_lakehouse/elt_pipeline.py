from __future__ import annotations

import os
import argparse
import subprocess
import sys
import webbrowser
from collections.abc import Callable
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from elt_lakehouse.spark.common.logger import get_logger
from elt_lakehouse.spark.common.spark_session import create_spark_session
from elt_lakehouse.spark.utils.memory import monitor_memory
from elt_lakehouse.tracking.context import bind_context, emit_event, event_has_succeeded
from elt_lakehouse.tracking.ids import IDGenerator

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

logger = get_logger(__name__)

DASHBOARD_HOST: str = os.getenv("DASHBOARD_HOST", "127.0.0.1")
DASHBOARD_PORT: str = os.getenv("DASHBOARD_PORT", "5000")
STAGE_ORDER: list[str] = ["bronze", "silver", "gold"]

ACTIONS: list[tuple[str, str]] = [
    ("init_data", "Download the source dataset and build profiling metadata."),
    ("init_db", "Initialize PostgreSQL schema, tables, and indexes (run once)."),
    ("build_pool", "Run only the pool generation stage."),
    ("build_dataset", "Run only the dataset build stage."),
    ("bronze", "Run only the Bronze ingestion stage."),
    ("silver", "Run only the Silver processing stage."),
    ("gold", "Run only the Gold aggregation stage."),
    (
        "publish",
        "Publish Gold Delta tables to PostgreSQL (requires POSTGRES_* env vars).",
    ),
    ("all", "Run the full ELT pipeline."),
    ("dashboard", "Start the monitoring dashboard."),
    ("test", "Run the test suite."),
]


class PipelineOrchestrator:
    """Orchestrates execution, tracking, and lifecycle of the ELT pipeline."""

    def __init__(self, args: argparse.Namespace) -> None:
        self.args: argparse.Namespace = args
        self._spark: SparkSession | None = None
        self.run_id: str = args.run_id or IDGenerator.run_id()
        # only the dataset stage mints a new batch_id.
        self.batch_id: str | None = args.batch_id

    @property
    def spark(self) -> SparkSession:
        if self._spark is None:
            self._spark = create_spark_session()
        return self._spark

    def _stop_spark(self) -> None:
        if self._spark is not None:
            self._spark.stop()
            self._spark = None

    def _initialize_source_data(self) -> None:
        from elt_lakehouse.spark.jobs.build_profile_job import run_profile_job
        from elt_lakehouse.spark.jobs.download_data import download_dataset

        download_dataset()
        run_profile_job()

    def _initialize_postgres(self) -> None:
        from elt_lakehouse.warehouse.postgres.configure import (
            configure_postgres_from_environment,
        )

        configure_postgres_from_environment()

    def _run_pool_stage(self) -> None:
        from elt_lakehouse.spark.jobs.pool_job import run_pool_job

        self._run_stage(stage="pool", fn=run_pool_job)

    def _run_dataset_stage(self) -> None:
        from elt_lakehouse.spark.jobs.dataset_job import run_dataset_job

        self.batch_id = self.batch_id or IDGenerator.batch_id()
        self._run_stage(stage="dataset", fn=run_dataset_job)

    def _run_bronze_stage(self) -> None:
        from elt_lakehouse.spark.jobs.bronze_job import run_bronze_ingestion

        self._run_stage(
            stage="bronze",
            fn=lambda: run_bronze_ingestion(spark=self.spark),
        )

    def _run_silver_stage(self) -> None:
        from elt_lakehouse.spark.jobs.silver_job import run_silver_processing

        self._run_stage(
            stage="silver",
            fn=lambda: run_silver_processing(spark=self.spark),
        )

    def _run_gold_stage(self) -> None:
        from elt_lakehouse.spark.jobs.gold_job import run_gold_stage

        self._run_stage(stage="gold", fn=run_gold_stage)

    def _run_publish_stage(self) -> None:
        from elt_lakehouse.serving.postgres_writer import publish_gold_tables

        self._run_stage(
            stage="publish",
            fn=lambda: publish_gold_tables(spark=self.spark),
        )

    def _run_full_pipeline(self) -> None:
        """Run all data stages in order: pool -> dataset -> bronze -> silver -> gold."""
        self._run_pool_stage()
        self._run_dataset_stage()
        self._run_bronze_stage()
        self._run_silver_stage()
        self._stop_spark()  # Free Spark memory before running dbt Gold
        self._run_gold_stage()

    def _launch_dashboard(self) -> None:
        webbrowser.open(f"http://{DASHBOARD_HOST}:{DASHBOARD_PORT}")
        subprocess.run(
            [
                sys.executable,
                "-m",
                "uvicorn",
                "elt_lakehouse.dashboard.app:app",
                "--host",
                DASHBOARD_HOST,
                "--port",
                DASHBOARD_PORT,
            ],
            check=True,
        )

    def _run_tests(self) -> None:
        subprocess.run([sys.executable, "-m", "pytest"], check=True)

    def _send_pipeline_report(self) -> None:
        from elt_lakehouse.report_sender.email_sender import send_pipeline_report

        try:
            send_pipeline_report()
        except Exception:
            logger.exception("Failed to send pipeline report via email.")

    def _run_from_stage(self, start: str) -> None:
        runners: dict[str, Callable[[], None]] = {
            "bronze": self._run_bronze_stage,
            "silver": self._run_silver_stage,
            "gold": self._run_gold_stage,
            "publish": self._run_publish_stage,
        }
        for stage in STAGE_ORDER[STAGE_ORDER.index(start) :]:
            if stage == "gold":
                self._stop_spark()
            runners[stage]()

    def _dispatch_action(self) -> None:
        handlers: dict[str, Callable[[], None]] = {
            "init_data": self._initialize_source_data,
            "init_db": self._initialize_postgres,
            "build_pool": self._run_pool_stage,
            "build_dataset": self._run_dataset_stage,
            "bronze": self._run_bronze_stage,
            "silver": self._run_silver_stage,
            "gold": self._run_gold_stage,
            "publish": self._run_publish_stage,
            "all": self._run_full_pipeline,
            "dashboard": self._launch_dashboard,
            "test": self._run_tests,
        }

        for flag, handler in handlers.items():
            if not getattr(self.args, flag):
                continue
            if getattr(self.args, "replay", False) and flag in STAGE_ORDER:
                self._run_from_stage(start=flag)
            else:
                handler()
            return

    def _run_stage(self, stage: str, fn: Callable[[], object]) -> None:
        if (
            self.batch_id
            and not getattr(self.args, "replay", False)
            and event_has_succeeded(
                batch_id=self.batch_id,
                stage=stage,
            )
        ):
            bind_context(
                run_id=self.run_id,
                batch_id=self.batch_id,
                execution_id=None,
                stage=stage,
            )
            emit_event(
                event_type="STAGE_SKIPPED", reason="Batch already processed successeded"
            )
            logger.info(
                "Skipping already-succeeded stage: %s (batch_id=%s). Pass --replay to force.",
                stage,
                self.batch_id,
            )
            bind_context(execution_id=None, stage="orchestration")
            return

        exec_id = IDGenerator.execution_id(stage)
        bind_context(
            run_id=self.run_id,
            batch_id=self.batch_id,
            execution_id=exec_id,
            stage=stage,
        )

        emit_event(event_type="STAGE_STARTED")
        logger.info("Starting stage: %s", stage)
        t0 = datetime.now(UTC)
        try:
            fn()
            duration = round((datetime.now(UTC) - t0).total_seconds(), 2)
            emit_event(event_type="STAGE_SUCCEEDED", duration_s=duration)
            logger.info("Completed stage: %s in %.2f seconds.", stage, duration)
        except Exception as exc:
            duration = round((datetime.now(UTC) - t0).total_seconds(), 2)
            emit_event(
                event_type="STAGE_FAILED",
                duration_s=duration,
                error_type=type(exc).__name__,
                error_message=str(exc)[:1000],
            )
            logger.exception("Stage failed: %s after %.2f seconds.", stage, duration)
            raise
        finally:
            bind_context(execution_id=None, stage="orchestration")

    @monitor_memory
    def run(self) -> None:
        """Execute the requested ELT pipeline action."""
        start_time = datetime.now(UTC)
        bind_context(
            run_id=self.run_id,
            batch_id=self.batch_id,
            stage="orchestration",
        )
        emit_event(event_type="RUN_STARTED")
        logger.info("Starting ELT pipeline.")
        try:
            self._dispatch_action()
            duration = round((datetime.now(UTC) - start_time).total_seconds(), 2)
            emit_event(event_type="RUN_SUCCEEDED", duration_s=duration)
            logger.info(
                "ELT pipeline completed successfully in %.2f seconds.", duration
            )
        except Exception as error:
            duration = round((datetime.now(UTC) - start_time).total_seconds(), 2)
            emit_event(
                event_type="RUN_FAILED",
                duration_s=duration,
                error_type=type(error).__name__,
                error_message=str(error)[:1000],
            )
            logger.exception("Pipeline failed with a critical error.")
        finally:
            self._stop_spark()
            if self.args.send_report:
                self._send_pipeline_report()
            bind_context(execution_id=None, stage="orchestration")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run the ELT pipeline.")

    parser.add_argument(
        "--send-report",
        action="store_true",
        help="Send the pipeline report via email after execution.",
    )
    parser.add_argument(
        "--run-id",
        type=str,
        default=None,
        help="Optional external run_id (e.g., passed by Airflow).",
    )
    parser.add_argument(
        "--batch-id",
        type=str,
        default=None,
        help="Optional existing batch_id to process or replay.",
    )
    parser.add_argument(
        "--replay",
        action="store_true",
        help="Force reprocessing of a batch even if it has already succeeded.",
    )

    group = parser.add_mutually_exclusive_group(required=True)
    for flag, description in ACTIONS:
        group.add_argument(
            f"--{flag.replace('_', '-')}",
            action="store_true",
            help=description,
        )
    return parser


def main() -> None:
    args = build_parser().parse_args()
    PipelineOrchestrator(args=args).run()


if __name__ == "__main__":
    main()

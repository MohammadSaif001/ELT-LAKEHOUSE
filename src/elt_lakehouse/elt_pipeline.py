import argparse
import subprocess
import sys
import webbrowser
from datetime import UTC, datetime
from typing import Any

from elt_lakehouse.spark.common.logger import get_logger
from elt_lakehouse.spark.common.spark_session import create_spark_session
from elt_lakehouse.tracking.ids import IDGenerator
from elt_lakehouse.spark.utils.memory import monitor_memory
from elt_lakehouse.tracking.context import bind_context, emit_event

logger = get_logger(__name__)

DASHBOARD_HOST: str = "127.0.0.1"
DASHBOARD_PORT: str = "5000"
ACTIONS: list[tuple[str, str]] = [
    ("init_data", "Download the source dataset and build profiling metadata."),
    ("init_db", "Initialize PostgreSQL schema, tables, and indexes (run once)."),
    ("build_pool", "Run only the pool generation stage."),
    ("build_dataset", "Run only the dataset build stage."),
    ("bronze", "Run only the Bronze ingestion stage."),
    ("silver", "Run only the Silver processing stage."),
    ("gold", "Run only the Gold aggregation stage."),
    ("publish", "Publish Gold Delta tables to PostgreSQL (requires POSTGRES_* env vars)."),
    ("all", "Run the full ELT pipeline."),
    ("dashboard", "Start the monitoring dashboard."),
    ("test", "Run the test suite."),
]


class PipelineOrchestrator:
    """Class to orchestrate the ELT pipeline."""

    def __init__(self, args: argparse.Namespace) -> None:
        self.args: Any = args
        self._spark: None = None
        self.run_id: str = args.run_id or IDGenerator.run_id()
        self.batch_id: str | None = args.batch_id or IDGenerator.batch_id()

    @property
    def spark(self):
        if self._spark is None:
            self._spark = create_spark_session()
        return self._spark

    def _stop_spark(self) -> None:
        if self._spark is not None:
            self._spark.stop()
            self._spark = None

    def _run_setup(self) -> None:
        from elt_lakehouse.spark.jobs.build_profile_job import run_profile_job
        from elt_lakehouse.spark.jobs.download_data import download_dataset

        download_dataset()
        run_profile_job()

    def _run_pool(self) -> None:
        from elt_lakehouse.spark.jobs.pool_job import run_pool_job

        exec_id = IDGenerator.execution_id("pool")
        bind_context(execution_id=exec_id)
        logger.info(
            "Stage: pool | run_id: %s | batch_id: %s | execution_id: %s",
            self.run_id,
            self.batch_id,
            exec_id,
        )
        run_pool_job()

    def _run_dataset(self) -> None:
        from elt_lakehouse.spark.jobs.dataset_job import run_dataset_job

        exec_id = IDGenerator.execution_id("dataset")
        self.batch_id = self.batch_id or IDGenerator.batch_id()
        self._execution_stage(stage="dataset", fn=run_dataset_job)
        logger.info(
            "Stage: dataset | run_id: %s | batch_id: %s | execution_id: %s",
            self.run_id,
            self.batch_id,
            exec_id,
        )

    def _run_bronze(self) -> None:
        from elt_lakehouse.spark.jobs.bronze_job import run_bronze_ingestion

        exec_id = IDGenerator.execution_id("bronze")
        self._execution_stage(stage="bronze", fn=lambda: run_bronze_ingestion)
        logger.info(
            "Stage: bronze | run_id: %s | batch_id: %s | execution_id: %s",
            self.run_id,
            self.batch_id,
            exec_id,
        )

    def _run_silver(self) -> None:
        from elt_lakehouse.spark.jobs.silver_job import run_silver_processing

        self._execution_stage(
            stage="silver", fn=lambda: run_silver_processing(spark=self.spark)
        )
        exec_id = IDGenerator.execution_id("silver")
        logger.info(
            "Stage: silver | run_id: %s | batch_id: %s | execution_id: %s",
            self.run_id,
            self.batch_id,
            exec_id,
        )

    def _run_gold(self) -> None:
        from elt_lakehouse.spark.jobs.gold_job import main as run_gold_processing

        self._execution_stage(stage="gold", fn=run_gold_processing)
        exec_id = IDGenerator.execution_id("gold")
        logger.info(
            "Stage: gold | run_id: %s | batch_id: %s | execution_id: %s",
            self.run_id,
            self.batch_id,
            exec_id,
        )


    def _serve_gold(self) -> None:
        from elt_lakehouse.serving.postgres_writer import publish_gold

        exec_id = IDGenerator.execution_id("serve_gold")
        self._execution_stage(stage="serve_gold", fn=lambda: publish_gold(spark=self.spark))
        logger.info(
            "Stage: serve_gold | run_id: %s | batch_id: %s | execution_id: %s",
            self.run_id,
            self.batch_id,
            exec_id,
        )
        
    def _setup_postgres(self) -> None:
        from elt_lakehouse.warehouse.postgres.configure import (
            configure_postgres_from_environment,
        )

        configure_postgres_from_environment()

    def _run_full_pipeline(self) -> None:
        """Order matters here: build_pool -> build_dataset -> bronze -> silver -> gold"""
        self._run_pool()
        self._run_dataset()
        self._run_bronze()
        self._run_silver()
        self._stop_spark()  # Stop Spark after silver processing to free up resources
        self._run_gold()
        self._serve_gold()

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

    def _send_report(self) -> None:
        from elt_lakehouse.report_sender.email_sender import send_pipeline_report

        try:
            send_pipeline_report()
        except Exception:
            logger.exception("Failed to send pipeline report via email.")

    def _dispatch(self) -> None:
        handlers = {
            "init_data": self._run_setup,
            "build_pool": self._run_pool,
            "build_dataset": self._run_dataset,
            "bronze": self._run_bronze,
            "silver": self._run_silver,
            "gold": self._run_gold,
            "publish": self._serve_gold,
            "init_db": self._setup_postgres,
            "all": self._run_full_pipeline,
            "dashboard": self._launch_dashboard,
            "test": self._run_tests,
        }

        for flag, handler in handlers.items():
            if getattr(self.args, flag):
                handler()
                return

    def _execution_stage(self, stage: str, fn: callable) -> None:
        exec_id = IDGenerator.execution_id(stage)
        bind_context(
            run_id=self.run_id,
            batch_id=self.batch_id,
            execution_id=exec_id,
            stage=stage,
        )

        emit_event(event_type="STAGE_STARTED")
        t0 = datetime.now(UTC)
        try:
            fn()
            duration = round((datetime.now(UTC) - t0).total_seconds())
            emit_event(event_type="STAGE_SUCCEEDED", duration_s=duration)
        except Exception as exc:
            duration = round((datetime.now(UTC) - t0).total_seconds())
            emit_event(
                event_type="STAGE_FAILED",
                duration_s=duration,
                error_type=type(exc).__name__,
                error_message=str(exc)[:1000],
            )
            raise

    @monitor_memory
    def run(self) -> None:
        """Elt-pipeline runner method."""

        start_time: datetime = datetime.now(UTC)
        bind_context(
            run_id=self.run_id,
            batch_id=self.batch_id,
            stage="orchestration",
        )
        emit_event(event_type="RUN_STARTED")
        logger.info("Starting ELT pipeline.")
        try:
            self._dispatch()
            duration: float = (datetime.now(UTC) - start_time).total_seconds()
            emit_event(event_type="RUN_SUCCEEDED", duration_s=duration)
            logger.info(
                "ELT pipeline completed successfully in %.2f seconds.", duration
            )

        except Exception as error:
            emit_event(
                event_type="RUN_FAILED",
                error_type=type(error).__name__,
                error_message=str(error)[:1000],
            )
            logger.exception(f"Pipeline failed with a critical error: {error}")
            raise
        finally:
            self._stop_spark()
            if self.args.send_report:
                self._send_report()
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
        help="Optional existing batch_id to process or replay",
    )

    group = parser.add_mutually_exclusive_group(required=True)

    for flag, description in ACTIONS:
        group.add_argument(
            f"--{flag.replace('_', '-')}", action="store_true", help=description
        )
    return parser


def main() -> None:
    args = build_parser().parse_args()
    PipelineOrchestrator(args=args).run()


if __name__ == "__main__":
    main()

"""Crash-and-replay idempotency tests for Bronze, Silver, and control-plane skip gates."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import pytest

from elt_lakehouse import elt_pipeline
from elt_lakehouse.elt_pipeline import PipelineOrchestrator
from elt_lakehouse.ingestion.core.writer import upsert_silver_table, write_delta
from elt_lakehouse.spark.common.spark_session import create_spark_session
from elt_lakehouse.tracking import context as tracking_context


@pytest.fixture(scope="module")
def spark():
    session = create_spark_session(app_name="ELT-Idempotency-Tests")
    yield session
    session.stop()


# ---------------------------------------------------------------------------
# 1. Control-plane event_has_succeeded & --replay skip gate tests (fast, no Spark)
# ---------------------------------------------------------------------------


def test_event_has_succeeded_guards_and_matching(tmp_path: Path, monkeypatch) -> None:
    events_file = tmp_path / "run_events.jsonl"
    monkeypatch.setattr(tracking_context, "EVENTS_FILES", events_file)

    # Missing file should return False, not raise FileNotFoundError
    assert tracking_context.event_has_succeeded("batch_1", "bronze") is False

    # Write a mix of valid events and one truncated/corrupted JSON line
    events_file.write_text(
        "\n".join(
            [
                json.dumps(
                    {
                        "event_type": "STAGE_SUCCEEDED",
                        "stage": "bronze",
                        "batch_id": "batch_1",
                    }
                ),
                "{corrupted_json_line",
                json.dumps(
                    {
                        "event_type": "STAGE_FAILED",
                        "stage": "silver",
                        "batch_id": "batch_1",
                    }
                ),
                json.dumps(
                    {
                        "event_type": "STAGE_SUCCEEDED",
                        "stage": "pool",
                        "batch_id": None,
                    }
                ),
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    assert tracking_context.event_has_succeeded("batch_1", "bronze") is True
    assert tracking_context.event_has_succeeded("batch_1", "silver") is False
    assert tracking_context.event_has_succeeded("batch_2", "bronze") is False
    assert tracking_context.event_has_succeeded(None, "pool") is False
    assert tracking_context.event_has_succeeded("-", "pool") is False


def test_run_stage_skips_completed_stage_unless_replay(monkeypatch) -> None:
    emitted: list[str] = []
    monkeypatch.setattr(
        elt_pipeline,
        "emit_event",
        lambda event_type, **kwargs: emitted.append(event_type),
    )
    monkeypatch.setattr(
        elt_pipeline,
        "event_has_succeeded",
        lambda batch_id, stage: batch_id == "batch_1" and stage == "bronze",
    )

    calls = 0

    def fake_bronze() -> None:
        nonlocal calls
        calls += 1

    # Without --replay: should skip and emit STAGE_SKIPPED
    args_skip = argparse.Namespace(
        run_id="run_test_1", batch_id="batch_1", replay=False, send_report=False
    )
    PipelineOrchestrator(args=args_skip)._run_stage(stage="bronze", fn=fake_bronze)
    assert calls == 0
    assert emitted == ["STAGE_SKIPPED"]

    # With --replay: should execute and emit STAGE_STARTED + STAGE_SUCCEEDED
    emitted.clear()
    args_replay = argparse.Namespace(
        run_id="run_test_2", batch_id="batch_1", replay=True, send_report=False
    )
    PipelineOrchestrator(args=args_replay)._run_stage(stage="bronze", fn=fake_bronze)
    assert calls == 1
    assert emitted == ["STAGE_STARTED", "STAGE_SUCCEEDED"]


# ---------------------------------------------------------------------------
# 2. Bronze replaceWhere idempotency test
# ---------------------------------------------------------------------------


def test_bronze_replace_where_is_idempotent(spark, tmp_path: Path) -> None:
    bronze_path = str(tmp_path / "orders_delta")

    batch_1_df = spark.createDataFrame(
        [("ord_1", "created"), ("ord_2", "shipped")],
        ["order_id", "order_status"],
    )
    batch_2_df = spark.createDataFrame(
        [("ord_3", "delivered")],
        ["order_id", "order_status"],
    )

    # Run 1 for batch_1
    tracking_context.bind_context(
        run_id="run_1", batch_id="batch_1", execution_id="exec_1", stage="bronze"
    )
    write_delta(batch_1_df, bronze_path, spark=spark)

    # Replay batch_1 (simulates retry after crash)
    tracking_context.bind_context(
        run_id="run_2", batch_id="batch_1", execution_id="exec_2", stage="bronze"
    )
    write_delta(batch_1_df, bronze_path, spark=spark)

    after_replay = spark.read.format("delta").load(bronze_path)
    assert after_replay.count() == 2

    # Run batch_2: must append without wiping batch_1
    tracking_context.bind_context(
        run_id="run_3", batch_id="batch_2", execution_id="exec_3", stage="bronze"
    )
    write_delta(batch_2_df, bronze_path, spark=spark)

    after_batch_2 = spark.read.format("delta").load(bronze_path)
    assert after_batch_2.count() == 3
    assert {r["order_id"] for r in after_batch_2.collect()} == {
        "ord_1",
        "ord_2",
        "ord_3",
    }


# ---------------------------------------------------------------------------
# 3. Silver MERGE idempotency test
# ---------------------------------------------------------------------------


def test_silver_merge_is_idempotent_and_updates_in_place(spark, tmp_path: Path) -> None:
    silver_path = str(tmp_path / "orders_silver")

    initial_df = spark.createDataFrame(
        [("ord_1", "created"), ("ord_2", "shipped")],
        ["order_id", "order_status"],
    )
    updated_df = spark.createDataFrame(
        [("ord_1", "delivered"), ("ord_3", "created")],
        ["order_id", "order_status"],
    )

    tracking_context.bind_context(
        run_id="run_1", batch_id="batch_1", execution_id="exec_1", stage="silver"
    )
    upsert_silver_table(initial_df, silver_path, ["order_id"], spark=spark)
    # Replay identical batch: zero duplicates
    upsert_silver_table(initial_df, silver_path, ["order_id"], spark=spark)
    assert spark.read.format("delta").load(silver_path).count() == 2

    # Apply batch_2 with 1 updated key (ord_1) + 1 new key (ord_3)
    tracking_context.bind_context(
        run_id="run_2", batch_id="batch_2", execution_id="exec_2", stage="silver"
    )
    upsert_silver_table(updated_df, silver_path, ["order_id"], spark=spark)

    rows = {
        r["order_id"]: r["order_status"]
        for r in spark.read.format("delta").load(silver_path).collect()
    }
    assert rows == {
        "ord_1": "delivered",
        "ord_2": "shipped",
        "ord_3": "created",
    }

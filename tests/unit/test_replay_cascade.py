from __future__ import annotations

import pytest

from elt_lakehouse import elt_pipeline
from elt_lakehouse.elt_pipeline import PipelineOrchestrator, build_parser


@pytest.fixture
def calls() -> list[str]:
    return []


def make_orchestrator(
    argv: list[str], calls: list[str], monkeypatch: pytest.MonkeyPatch
) -> PipelineOrchestrator:
    orch = PipelineOrchestrator(build_parser().parse_args(argv))
    for state in ("pool", "dataset", "bronze", "silver", "gold", "publish"):
        monkeypatch.setattr(
            orch, f"_run_{state}_stage", lambda s=state: calls.append(s)
        )
    monkeypatch.setattr(orch, "_stop_spark", lambda: calls.append("stop_spark"))
    return orch


def test_silver_replay_runs_gold_too(calls, monkeypatch):
    orch = make_orchestrator(["--silver", "--replay"], calls, monkeypatch)
    orch._dispatch_action()
    assert calls == ["silver", "stop_spark", "gold"]


def test_bronze_replay_runs_everything_after(calls, monkeypatch):
    orch = make_orchestrator(["--bronze", "--replay"], calls, monkeypatch)
    orch._dispatch_action()
    assert calls == ["bronze", "silver", "stop_spark", "gold"]


def test_gold_replay_runs_only_gold(calls, monkeypatch):
    orch = make_orchestrator(["--gold", "--replay"], calls, monkeypatch)
    orch._dispatch_action()
    assert calls == ["stop_spark", "gold"]


def test_silver_without_replay_runs_only_silver(calls, monkeypatch):
    orch = make_orchestrator(["--silver"], calls, monkeypatch)
    orch._dispatch_action()
    assert calls == ["silver"]


@pytest.mark.parametrize(
    "flag, state",
    [
        ("--build-pool", "pool"),
        ("--build-dataset", "dataset"),
    ],
)
def test_pool_and_dataset_never_cascade(flag, state, calls, monkeypatch):
    orch = make_orchestrator([flag, "--replay"], calls, monkeypatch)
    orch._dispatch_action()
    assert calls == [state]


def test_publish_replay_is_not_part_of_cascade(calls, monkeypatch):
    orch = make_orchestrator(["--publish", "--replay"], calls, monkeypatch)
    orch._dispatch_action()
    assert calls == ["publish"]


def test_dashboard_action_does_not_emit_pipeline_run_events(monkeypatch):
    orch = PipelineOrchestrator(build_parser().parse_args(["--dashboard"]))
    monkeypatch.setattr(orch, "_dispatch_action", lambda: None)
    monkeypatch.setattr(orch, "_stop_spark", lambda: None)
    emitted = []
    monkeypatch.setattr(
        elt_pipeline, "emit_event", lambda **event: emitted.append(event)
    )

    orch.run()

    assert emitted == []


@pytest.mark.parametrize("replay,should_run", [(False, False), (True, True)])
def test_run_stage_skip_vs_replay(replay, should_run, monkeypatch):
    argv = ["--gold", "--batch-id", "bat_day_20261213_abcd1234"] + (
        ["--replay"] if replay else []
    )
    orch = PipelineOrchestrator(build_parser().parse_args(argv))

    monkeypatch.setattr(elt_pipeline, "event_has_succeeded", lambda **_: True)
    monkeypatch.setattr(elt_pipeline, "emit_event", lambda **_: None)
    monkeypatch.setattr(elt_pipeline, "bind_context", lambda **_: None)

    ran = []
    orch._run_stage(stage="gold", fn=lambda: ran.append(1))
    assert bool(ran) is should_run

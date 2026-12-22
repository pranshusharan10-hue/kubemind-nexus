import asyncio
import json
from collections import Counter
from datetime import timedelta
from uuid import uuid4

import pytest
from pydantic import ValidationError

from lab.faults import Fault, FaultState, revision_delay
from kubemind_nexus.cli import main
from kubemind_nexus.experiments import control, runner
from kubemind_nexus.experiments.checkpoint import Dataset, locked, load
from kubemind_nexus.experiments.plan import Case, matrix
from kubemind_nexus.experiments.quality import assess
from kubemind_nexus.experiments.report import aggregate, predictions
from kubemind_nexus.lab.infrastructure import LabError
from kubemind_nexus.models import RecordingQuality, Run, Source
from kubemind_nexus.replay import Replay
from kubemind_nexus.simulation import EPOCH, SimulationConfig, generate
from kubemind_nexus.storage import Store


def test_full_matrix_and_reproducibility():
    cases = matrix("full")
    assert len(cases) == len({c.key for c in cases}) == 72
    assert cases == matrix("full")
    assert cases != matrix("full", 43)
    assert sum(c.root is not None for c in cases) == 60
    groups = Counter((c.family, c.target, c.traffic) for c in cases if c.root)
    assert len(groups) == 30 and set(groups.values()) == {2}
    assert {c.family for c in matrix("smoke")} == {"steady", "latency", "errors"}
    assert "distractor" in {c.family for c in matrix("pilot")}


@pytest.mark.parametrize("family,intensity", [("latency", 351), ("errors", 61),
                                               ("cpu", 31), ("memory", 25)])
def test_fault_bounds(family, intensity):
    with pytest.raises(ValidationError):
        Fault(family=family, duration=10, intensity=intensity, fraction=1, seed=1)
    with pytest.raises(ValidationError):
        Fault(family=family, duration=121, intensity=1, fraction=1, seed=1)


def test_target_rejection():
    with pytest.raises(LabError):
        control.deployment(None, "unrelated")
    with pytest.raises(ValidationError):
        Case(family="latency", target="gateway", seed=1, workload_seed=2,
             repetition=0, intensity=200)


def test_fault_expiry_cancel_and_memory():
    state = FaultState()
    state.activate(Fault(family="memory", duration=10, intensity=4, fraction=1, seed=2))
    for _ in range(8):
        state.tick()
    assert state.status()["allocated_mib"] == 4
    state.deadline = 0
    state.tick()
    assert not state.status()["active"] and state.status()["allocated_mib"] == 0
    state.activate(Fault(family="errors", duration=10, intensity=60, fraction=1, seed=2))
    state.clear()
    state.clear()
    assert not asyncio.run(state.apply())


def test_fault_seed():
    async def sequence():
        state = FaultState()
        state.activate(Fault(family="errors", duration=10, intensity=50, fraction=1, seed=42))
        outcomes = [await state.apply() for _ in range(20)]
        state.clear()
        return outcomes
    a, b = asyncio.run(sequence()), asyncio.run(sequence())
    assert a == b and any(a) and not all(a)


def test_revision_expiry(monkeypatch):
    monkeypatch.setenv("APP_VARIANT", "b")
    monkeypatch.setenv("APP_VARIANT_UNTIL", "0")
    assert revision_delay() == 0


def test_lock_and_checkpoint_resume(tmp_path, monkeypatch):
    store = Store(tmp_path / "data")
    dataset = Dataset(store.root, "smoke")
    class FakeLab:
        def preflight(self):
            return {"ready": True}
    monkeypatch.setattr(control, "cleanup", lambda lab: {})
    monkeypatch.setattr(runner.workflow, "status", lambda lab: {"ready": True})
    calls = []
    def perform(lab, store, case, attempt, persist, retain):
        calls.append(case.key)
        attempt.update(status="valid", recovered=True)
        persist()
    monkeypatch.setattr(runner, "perform", perform)
    with locked(tmp_path / "state"):
        with pytest.raises(LabError):
            with locked(tmp_path / "state"):
                pass
        assert runner.execute(FakeLab(), store, dataset)["valid"] == 3
    saved = Dataset(store.root)
    assert runner.execute(FakeLab(), store, saved)["valid"] == 3
    assert len(calls) == 3 and saved.counts()["attempts"] == 3


def test_split_isolation(tmp_path):
    dataset = Dataset(tmp_path, "full")
    dataset.persist()
    for entry in dataset.state["cases"].values():
        entry["attempts"] = [{"run_id": str(uuid4()), "status": "valid"}]
    dataset.persist()
    first = dataset.split()
    second = Dataset(tmp_path).split()
    assert first == second
    sets = {split: {run for a in first.values() if a["split"] == split for run in a["run_ids"]}
            for split in ("train", "validation", "test")}
    assert all(sets.values())
    assert not sets["train"] & sets["test"] and not sets["validation"] & sets["test"]
    assert sum(map(len, sets.values())) == 72


def test_quality_invalid_and_insufficient():
    case = next(c for c in matrix("smoke") if c.root)
    run = Run(run_id=uuid4(), source=Source.LOCAL_KUBERNETES, created_at=EPOCH,
              sampling_interval_seconds=5, recording=RecordingQuality(
                  started_at=EPOCH, ended_at=EPOCH+timedelta(seconds=100),
                  status="partial", streams={}, trace_count=0, relationships=()))
    assert assess(case, run, [], {"recovered": False})[0] == "recovery_failed"
    assert assess(case, run, [], {"recovered": True, "applied": False})[0] == "intervention_failed"
    window = [EPOCH.isoformat(), (EPOCH+timedelta(seconds=30)).isoformat()]
    attempt = {"recovered": True, "applied": True, "windows": dict.fromkeys(
        ("baseline", "incident", "recovery"), window)}
    assert assess(case, run, [], attempt)[0] == "insufficient_observations"


def test_blinding_same_telemetry_different_evaluator_labels(tmp_path):
    store = Store(tmp_path / "data")
    run, points, labels = generate(SimulationConfig())
    store.ingest(run, points)
    dataset = Dataset(store.root, "smoke")
    dataset.persist()
    snapshot = Replay(store, run.run_id, EPOCH+timedelta(seconds=590)).snapshot()
    first = predictions(snapshot)
    entry = next(iter(dataset.state["cases"].values()))
    entry["config"]["family"] = "changed-evaluator-label"
    dataset.persist()
    assert load(dataset.path)["cases"]
    second = predictions(Replay(store, run.run_id, snapshot.at).snapshot())
    assert first["severity"] == second["severity"] and first["earliest"] == second["earliest"]
    assert labels.scenario not in snapshot.run.model_dump_json()


def test_metrics_misses_are_zero_credit():
    rows = [
        {"root": "inventory", "severity": ["inventory"], "healthy_seconds": 0,
         "healthy_alerts": 0, "detection_seconds": 10, "severity_execution_ms": 1},
        {"root": "payment", "severity": [], "healthy_seconds": 0,
         "healthy_alerts": 0, "detection_seconds": None, "severity_execution_ms": 1},
        {"root": None, "severity": [], "healthy_seconds": 30,
         "healthy_alerts": 0, "detection_seconds": None, "severity_execution_ms": 1},
    ]
    report = aggregate(rows, "severity")
    assert report["top1"] == report["mrr"] == .5
    assert report["conditional_top1"] == 1 and report["missed_incidents"] == 1
    assert report["healthy_count"] == 1


def test_cli_plan(tmp_path, capsys):
    assert main(["--data-dir", str(tmp_path), "experiments", "plan", "--profile", "full"]) == 0
    assert json.loads(capsys.readouterr().out)["count"] == 72


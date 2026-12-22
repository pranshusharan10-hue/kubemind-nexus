import asyncio
from datetime import timedelta
from uuid import uuid4

import pytest
import httpx
from pydantic import ValidationError

from kubemind_nexus.anomaly import Status, detect
from kubemind_nexus.api import create_app
from kubemind_nexus.cli import main
from kubemind_nexus.config import InvalidBundle
from kubemind_nexus.evaluation import TruthStore
from kubemind_nexus.investigation import investigate
from kubemind_nexus.models import Metric, Span, TELEMETRY
from kubemind_nexus.replay import Replay
from kubemind_nexus.simulation import EPOCH, Scenario, SimulationConfig, generate
from kubemind_nexus.storage import Store


@pytest.fixture
def generated():
    return generate(SimulationConfig())


def test_contract_validation(generated):
    _, items, _ = generated
    metric = next(item for item in items if isinstance(item, Metric))
    data = metric.model_dump()
    for update in (
        {"event_time": "2025-01-01T00:00:00"},
        {"event_time": 123456},
        {"observed_at": EPOCH - timedelta(seconds=1)},
        {"unit": "incorrect"}, {"value": -1.0}, {"value": float("nan")},
        {"value": 1.1}, {"schema_version": 2}, {"value": None},
    ):
        with pytest.raises(ValidationError):
            TELEMETRY.validate_python(data | update)
    span = next(item for item in items if isinstance(item, Span))
    with pytest.raises(ValidationError):
        TELEMETRY.validate_python(span.model_dump() | {"duration_ms": 100000})


def test_storage_roundtrip(tmp_path, generated):
    run, observations, _ = generated
    store = Store(tmp_path / "primary")
    assert store.ingest(run, observations) == len(observations)
    assert store.ingest(run, observations) == 0
    reopened = Store(tmp_path / "primary")
    assert reopened.run(run.run_id) == run
    assert len(reopened.query(run.run_id)) == len(observations)
    bundle = tmp_path / "export.gz"
    reopened.export_bundle(run.run_id, bundle)
    target = Store(tmp_path / "target")
    assert target.import_bundle(bundle) == len(observations)
    assert target.import_bundle(bundle) == 0
    assert target.query(run.run_id) == reopened.query(run.run_id)
    assert len(target.query(run.run_id, limit=4, offset=2)) == 4
    first = observations[0]
    conflicting = first.model_copy(update={"version": "conflict"})
    with pytest.raises(InvalidBundle):
        target.ingest(run, [conflicting])
    bundle.write_bytes(b"corrupt")
    with pytest.raises(InvalidBundle):
        target.import_bundle(bundle)
    next(target.bundle_dir.glob("*.gz")).write_bytes(b"corrupt")
    with pytest.raises(InvalidBundle):
        target.query(run.run_id)


def test_determinism_and_span_nesting():
    config = SimulationConfig()
    run_id = uuid4()
    assert generate(config, run_id) == generate(config, run_id)
    first = generate(config)
    second = generate(config)
    assert first[0].run_id != second[0].run_id
    assert {o.observation_id for o in first[1]}.isdisjoint(o.observation_id for o in second[1])
    spans = {item.span_id: item for item in first[1] if isinstance(item, Span)}
    for span in spans.values():
        if span.parent_span_id:
            parent = spans[span.parent_span_id]
            assert parent.trace_id == span.trace_id
            assert parent.start_time <= span.start_time <= span.end_time <= parent.end_time


@pytest.mark.parametrize("scenario,status,root", [
    (Scenario.HEALTHY, Status.HEALTHY, None),
    (Scenario.LATENCY, Status.ANOMALY, "inventory"),
    (Scenario.CPU, Status.ANOMALY, "payment"),
    (Scenario.MEMORY, Status.ANOMALY, "inventory"),
    (Scenario.MISSING, Status.MISSING, None),
    (Scenario.BURST, Status.HEALTHY, None),
])
def test_scenario(tmp_path, scenario, status, root):
    run, items, truth = generate(SimulationConfig(scenario=scenario))
    store = Store(tmp_path)
    store.ingest(run, items)
    replay = Replay(store, run.run_id, EPOCH + timedelta(seconds=590))
    result = investigate(replay.snapshot())
    assert result.status == status
    if root:
        assert result.suspects[0].service == root == truth.root_service
    else:
        assert not result.suspects
    assert investigate(replay.seek(EPOCH + timedelta(seconds=150)).snapshot()).status == Status.HEALTHY


def test_replay_future_and_late_arrival(tmp_path, generated):
    run, items, truth = generated
    store = Store(tmp_path / "telemetry")
    at = EPOCH + timedelta(seconds=150)
    before = [item for item in items if item.observed_at <= at]
    after = [item for item in items if item.observed_at > at]
    store.ingest(run, before)
    replay = Replay(store, run.run_id, at)
    original = replay.snapshot()
    diagnosis = investigate(original)
    late = next(item for item in before if isinstance(item, Metric)).model_copy(update={
        "observation_id": uuid4(), "observed_at": at + timedelta(seconds=20),
    })
    store.ingest(run, [late, *after])
    assert replay.snapshot() == original
    assert investigate(replay.snapshot()) == diagnosis
    forward = replay.step(60)
    assert late in forward.snapshot().observations
    assert forward.step(-60).snapshot() == original
    assert all(item.event_time <= at and item.observed_at <= at for item in original.observations)
    assert all(item.service == "inventory" for item in replay.snapshot(60, "inventory").observations)
    evaluator = TruthStore(tmp_path / "evaluation")
    evaluator.save(truth)
    assert evaluator.read(run.run_id) == truth
    assert set(original.run.model_dump()) == {
        "run_id", "source", "created_at", "sampling_interval_seconds", "schema_version",
    }
    assert "scenario" not in diagnosis.model_dump_json()
    assert truth.scenario not in str(list(store.bundle_dir.iterdir()))
    bundle = tmp_path / "opaque.gz"
    store.export_bundle(run.run_id, bundle)
    import gzip
    assert truth.scenario.encode() not in gzip.decompress(bundle.read_bytes())


def test_constant_and_insufficient(tmp_path, generated):
    run, items, _ = generated
    store = Store(tmp_path)
    items = [
        item.model_copy(update={"value": 0.35})
        if isinstance(item, Metric) and item.measurement == "cpu_utilization" else item
        for item in items
    ]
    store.ingest(run, items)
    early = Replay(store, run.run_id, EPOCH)
    assert investigate(early.snapshot()).status == Status.INSUFFICIENT
    findings = detect(early.step(150).snapshot())
    assert all(f.status == Status.HEALTHY for f in findings)


def test_api(tmp_path, generated):
    run, items, truth = generated
    Store(tmp_path).ingest(run, items)
    TruthStore(tmp_path / "evaluation").save(truth)
    async def check():
        transport = httpx.ASGITransport(app=create_app(tmp_path))
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            assert (await client.get("/health")).status_code == 200
            assert (await client.get("/openapi.json")).status_code == 200
            assert len((await client.get("/api/v1/runs")).json()) == 1
            prefix = f"/api/v1/runs/{run.run_id}"
            assert (await client.get(prefix)).json()["source"] == "synthetic"
            params = {"at": "2025-01-01T00:02:30Z"}
            for route in ("services", "metrics", "traces", "events", "deployments",
                          "replay", "anomalies", "investigation"):
                response = await client.get(f"{prefix}/{route}", params=params)
                assert response.status_code == 200, response.text
                assert truth.scenario not in response.text
            metrics = (await client.get(f"{prefix}/metrics", params=params | {
                "limit": 2, "service": "inventory",
            })).json()
            assert len(metrics) == 2 and all(m["service"] == "inventory" for m in metrics)
            assert (await client.get(f"{prefix}/metrics")).status_code == 422
            invalid = await client.get(f"{prefix}/metrics", params={"at": "2025-01-01T00:00:00"})
            assert invalid.status_code == 422
            assert (await client.get(f"/api/v1/runs/{uuid4()}")).status_code == 404

    asyncio.run(check())


def test_cli_workflow(tmp_path, capsys):
    import json
    args = ["--data-dir", str(tmp_path)]
    assert main(args + ["doctor"]) == 0
    capsys.readouterr()
    assert main(args + ["demo"]) == 0
    demo = json.loads(capsys.readouterr().out)
    assert demo["earlier"]["status"] == "healthy"
    assert demo["later"]["suspects"][0]["service"] == "inventory"
    run = demo["run"]["run_id"]
    assert main(args + ["runs"]) == 0
    assert main(args + ["info", run]) == 0
    assert main(args + ["replay", run, "--at", "2025-01-01T00:02:30Z"]) == 0
    assert main(args + ["anomalies", run, "--at", "2025-01-01T00:02:30Z"]) == 0
    assert main(args + ["investigate", run, "--at", "2025-01-01T00:09:50Z"]) == 0
    bundle = tmp_path / "export.gz"
    assert main(args + ["export", run, str(bundle)]) == 0
    assert main(args + ["import", str(bundle)]) == 0


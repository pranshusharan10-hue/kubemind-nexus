"""Offline contract and orchestration tests; no Docker or Kubernetes required."""

import asyncio
import json
from datetime import UTC, datetime, timedelta
from threading import Event
from uuid import uuid4

import httpx
import pytest

from kubemind_nexus.api import create_app
from kubemind_nexus.cli import main
from kubemind_nexus.config import InvalidBundle
from kubemind_nexus.lab import infrastructure, kubernetes, prometheus, tracing, traffic
from kubemind_nexus.lab.http import get_json
from kubemind_nexus.lab.infrastructure import CLUSTER, CONTEXT, Lab, LabError, NAMESPACE, SERVICES
from kubemind_nexus.lab.recorder import REQUIRED_METRICS, record
from kubemind_nexus.models import Measurement, Metric, Run, Source, Span
from kubemind_nexus.replay import Replay
from kubemind_nexus.storage import Store

NOW = datetime(2025, 1, 1, tzinfo=UTC)


def test_tool_discovery(tmp_path, monkeypatch):
    monkeypatch.setattr(infrastructure.shutil, "which", lambda name: None)
    with pytest.raises(LabError):
        infrastructure.tool(tmp_path, "kind")
    path = tmp_path / "tools"
    path.mkdir()
    name = "kind.exe" if infrastructure.os.name == "nt" else "kind"
    binary = path / name
    binary.touch()
    assert infrastructure.tool(tmp_path, "kind") == str(binary)


def test_cluster_ownership_and_context(tmp_path, monkeypatch):
    lab = Lab(tmp_path)
    lab.state.mkdir()
    lab.config.touch()
    lab.owner.write_text(json.dumps({"node_id": "ours", "namespace_uid": "uid", "token": "token"}))
    monkeypatch.setattr(lab, "clusters", lambda: {CLUSTER})
    monkeypatch.setattr(lab, "node", lambda: ("ours", "https://127.0.0.1:12345"))
    valid = {"current-context": CONTEXT, "contexts": [{"name": CONTEXT}],
             "clusters": [{"cluster": {"server": "https://127.0.0.1:12345"}}]}
    ns = {"metadata": {"uid": "uid", "annotations": {"kubemind.io/owner": "token"},
                       "labels": {"app.kubernetes.io/part-of": CLUSTER}}}
    monkeypatch.setattr(lab, "kubectl", lambda *args: json.dumps(valid if args[0] == "config" else ns))
    lab.verify()
    assert lab.create() is False
    valid["current-context"] = "foreign"
    with pytest.raises(LabError, match="context"):
        lab.verify()
    calls = []
    monkeypatch.setattr(lab, "kind", lambda *args, **kw: calls.append(args))
    with pytest.raises(LabError):
        lab.down()
    assert not calls
    valid["current-context"] = CONTEXT
    ns["metadata"]["annotations"]["kubemind.io/owner"] = "foreign"
    with pytest.raises(LabError, match="ownership"):
        lab.verify()


def test_reader_token_cleanup(tmp_path, monkeypatch):
    lab = Lab(tmp_path)
    lab.state.mkdir()
    monkeypatch.setattr(lab, "verify", lambda: None)
    monkeypatch.setattr(lab, "kubectl_args", lambda path=None: [str(path)])
    monkeypatch.setattr(lab, "kubectl",
                        lambda *args: '{"contexts":[{"context":{"user":"admin"}}]}'
                        if args[0] == "config" else "fictional-token")
    from pathlib import Path
    with pytest.raises(RuntimeError), lab.reader() as args:
        path = Path(args[0])
        config = json.loads(path.read_text())
        assert config["users"][0]["name"] == "telemetry-reader"
        raise RuntimeError("simulated cancellation")
    assert not path.exists()


def test_forward_cleanup_on_cancellation(tmp_path, monkeypatch):
    lab = Lab(tmp_path)
    lab.state.mkdir()
    monkeypatch.setattr(lab, "verify", lambda: None)
    monkeypatch.setattr(lab, "kubectl_args", lambda: ["kubectl"])
    terminated = []

    class Process:
        def __init__(self, args, stdout, stderr):
            stdout.write(b"Forwarding from 127.0.0.1:12345 -> 8080\n")
            stdout.flush()

        def poll(self):
            return None

        def terminate(self):
            terminated.append(True)

        def wait(self, timeout):
            return 0

    from contextlib import nullcontext
    monkeypatch.setattr(infrastructure.subprocess, "Popen", Process)
    monkeypatch.setattr(infrastructure.socket, "create_connection", lambda *a, **kw: nullcontext())
    with pytest.raises(RuntimeError), lab.forward("gateway", 8080) as base:
        assert base == "http://127.0.0.1:12345"
        raise RuntimeError("cancel")
    assert terminated == [True]


def vector(value="0.25", service="inventory", at=NOW):
    return {"status": "success", "data": {"resultType": "vector", "result": [
        {"metric": {"service": service}, "value": [at.timestamp(), value]},
    ]}}


def test_prometheus_units_missing_and_rate_queries():
    run = uuid4()
    point = prometheus.parse_vector(vector(), Measurement.PROCESS_CPU, run, NOW)[0]
    assert point.unit == "cpu_cores" and point.value == .25
    assert point.source == Source.PROMETHEUS
    assert prometheus.parse_vector(vector("NaN"), Measurement.ERROR, run, NOW) == []
    assert prometheus.parse_vector(vector("0"), Measurement.ERROR, run, NOW)[0].value == 0
    assert prometheus.parse_vector(vector(service="other"), Measurement.ERROR, run, NOW) == []
    with pytest.raises(LabError, match="ahead"):
        prometheus.parse_vector(vector(at=NOW+timedelta(seconds=1)), Measurement.ERROR, run, NOW)
    # Prometheus rate() corrects counter resets before service aggregation.
    assert "sum by (service) (rate(" in prometheus.QUERIES[Measurement.THROUGHPUT]
    assert " > 0" in prometheus.QUERIES[Measurement.ERROR]
    assert "histogram_quantile(0.95" in prometheus.QUERIES[Measurement.LATENCY]
    assert "sum by (service, le)" in prometheus.QUERIES[Measurement.LATENCY]
    assert "1000 *" in prometheus.QUERIES[Measurement.LATENCY_P99]
    histogram = vector("12")
    histogram["data"]["result"][0]["metric"]["le"] = "+Inf"
    bucket = prometheus.parse_vector(histogram, Measurement.REQUEST_DURATION_BUCKET, run, NOW)[0]
    assert bucket.histogram_upper_seconds == "+Inf" and bucket.value == 12
    assert bucket.unit == "count"


def raw_span(service, span_id, parent=None):
    value = {"traceId": "1"*32, "spanId": f"{span_id:016x}",
             "startTimeUnixNano": str(int(NOW.timestamp())*10**9),
             "endTimeUnixNano": str(int(NOW.timestamp())*10**9+10000000),
             "kind": "SPAN_KIND_SERVER", "name": "private raw name",
             "attributes": [{"key": "http.response.status_code", "value": {"intValue": "200"}}]}
    if parent:
        value["parentSpanId"] = f"{parent:016x}"
    return {"service": service, "span": value, "received_at": (NOW+timedelta(seconds=1)).isoformat()}


def test_real_span_conversion_and_parent_reconstruction():
    run_id = uuid4()
    at = NOW+timedelta(seconds=2)
    spans = [tracing.convert(raw_span(s, n, p), run_id, at) for s, n, p in (
        ("payment", 4, 2), ("inventory", 3, 2), ("checkout", 2, 1), ("gateway", 1, None),
    )]
    assert all(span.duration_ms == 10 and span.http_status == 200 for span in spans)
    assert "private" not in spans[0].operation
    assert tracing.relationships(spans) == (tracing.EXPECTED, 1)
    assert tracing.relationships(spans[:-1])[1] == 0
    assert tracing.convert(raw_span("payment", 4, 2), run_id, at).observation_id == spans[0].observation_id
    with pytest.raises(ValueError, match="ahead"):
        tracing.convert(raw_span("gateway", 1), run_id, NOW)


def test_trace_cursor_retry_preserves_uncommitted_page(monkeypatch):
    reader = tracing.TraceReader("http://127.0.0.1:12345")
    reader.generation = "one"
    reader.cursor = 0
    record = raw_span("gateway", 1) | {"sequence": 1}
    calls = 0

    def fetch(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise LabError("temporary receiver failure")
        return {"generation": "one", "head": 2 if calls == 1 else 1,
                "first": 1, "records": [record]}

    monkeypatch.setattr(tracing, "get_json", fetch)
    with pytest.raises(LabError):
        reader.collect(uuid4(), NOW)
    assert reader.cursor == 0
    spans, issues = reader.collect(uuid4(), NOW)
    assert len(spans) == 1 and not issues and reader.cursor == 1


def workload_fixture():
    items = []
    for service in SERVICES:
        common = {"namespace": NAMESPACE}
        items.extend([
            {"kind": "Deployment", "metadata": common | {"name": service,
             "annotations": {"deployment.kubernetes.io/revision": "1"}},
             "spec": {"replicas": 1}, "status": {"availableReplicas": 1}},
            {"kind": "ReplicaSet", "metadata": common | {"name": service+"-rs",
             "ownerReferences": [{"kind": "Deployment", "name": service}]}},
            {"kind": "Service", "metadata": common | {"name": service},
             "spec": {"selector": {kubernetes.LABEL: service}}},
            {"kind": "Pod", "metadata": common | {"name": service+"-pod", "uid": service+"-uid",
             "labels": {kubernetes.LABEL: service, "app.kubernetes.io/version": "0.2.0"},
             "ownerReferences": [{"kind": "ReplicaSet", "name": service+"-rs"}]},
             "spec": {"containers": [{"name": service, "resources": {"limits": {"cpu": "500m"}}}]},
             "status": {"phase": "Running", "containerStatuses": [{"name": service, "ready": True,
                         "restartCount": 0, "state": {"running": {}}}]}},
        ])
    items.append({"kind": "Event", "metadata": {"namespace": NAMESPACE, "uid": "event"},
                  "involvedObject": {"kind": "Pod", "name": "gateway-pod"},
                  "lastTimestamp": NOW.isoformat(), "type": "Normal", "reason": "Started",
                  "message": "token=fictional-secret https://private.invalid"})
    return {"items": items}


def test_kubernetes_normalization_and_sanitization():
    from kubemind_nexus.models import KubernetesEvent, Service
    items, issues = kubernetes.normalize(workload_fixture(), uuid4(), NOW)
    assert not issues
    services = [item for item in items if isinstance(item, Service)]
    assert {s.service for s in services} == set(SERVICES)
    assert all(s.workload.ready and s.workload.network_service == s.service for s in services)
    assert services[0].workload.limits["cpu"] == "500m"
    event = next(item for item in items if isinstance(item, KubernetesEvent))
    assert "fictional-secret" not in event.sanitized_message
    assert event.reason == "Started"


def test_record_roundtrip_and_replay(tmp_path):
    # These fixtures are offline-only. No fixture run touches the project's data directory.
    store = Store(tmp_path / "primary")
    def metrics(run, start):
        return [prometheus.parse_vector(vector("0.1", service, datetime.now(UTC)), m, run,
                                         datetime.now(UTC))[0]
                for service in SERVICES for m in REQUIRED_METRICS], []
    def spans(run, start):
        at = NOW+timedelta(seconds=2)
        points = [tracing.convert(raw_span(s, n, p), run, at) for s, n, p in (
            ("gateway", 1, None), ("checkout", 2, 1), ("inventory", 3, 2), ("payment", 4, 2),
        )]
        return points+points, []
    def kube(run, start):
        return kubernetes.normalize(workload_fixture(), run, datetime.now(UTC))
    run = record(store, {Source.PROMETHEUS: metrics, Source.OPENTELEMETRY: spans,
                         Source.KUBERNETES: kube}, 1, 1, drain_seconds=0)
    assert run.source == Source.LOCAL_KUBERNETES
    assert run.recording.status == "complete"
    assert run.recording.trace_count == 1
    assert run.recording.streams["opentelemetry"].observations == 4
    assert run.recording.relationships == tuple(sorted(tracing.EXPECTED))
    reopened = Store(store.root)
    assert reopened.run(run.run_id) == run
    bundle = tmp_path / "real.jsonl.gz"
    reopened.export_bundle(run.run_id, bundle)
    target = Store(tmp_path / "imported")
    assert target.import_bundle(bundle) == len(reopened.query(run.run_id))
    assert target.import_bundle(bundle) == 0
    early = Replay(target, run.run_id, NOW).snapshot()
    assert not early.observations
    assert early.run.recording is None
    late = Replay(target, run.run_id, run.recording.ended_at).snapshot()
    assert any(isinstance(o, Span) for o in late.observations)
    assert any(isinstance(o, Metric) for o in late.observations)
    assert late.run.recording is None

    async def api_check():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=create_app(target.root)),
                                    base_url="http://test") as client:
            response = await client.get(f"/api/v1/runs/{run.run_id}")
            assert response.json()["recording"]["status"] == "complete"
            response = await client.get(f"/api/v1/runs/{run.run_id}/traces",
                                        params={"at": run.recording.ended_at.isoformat()})
            assert response.status_code == 200 and len(response.json()) == 4
    asyncio.run(api_check())
    with pytest.raises(InvalidBundle):
        target.ingest(Run(run_id=uuid4(), source=Source.SYNTHETIC, created_at=NOW,
                          sampling_interval_seconds=5), late.observations)


def test_missing_and_interrupted_recording(tmp_path):
    store = Store(tmp_path)
    run = record(store, {}, 1, 1, drain_seconds=0)
    assert run.recording.status == "partial"
    assert all(s.failed_polls for s in run.recording.streams.values())
    stop = Event()
    stop.set()
    interrupted = record(store, {}, 60, 5, stop, drain_seconds=0)
    assert interrupted.recording.status == "interrupted"
    assert len(store.runs()) == 2


def test_traffic_url_and_limits(monkeypatch):
    with pytest.raises(LabError, match="local verified"):
        get_json("https://example.com", "/checkout")
    monkeypatch.setattr(traffic, "get_json", lambda *a, **kw: {"accepted": True})
    config = traffic.TrafficConfig(duration=1, rate=100, max_requests=3)
    result = traffic.generate("http://127.0.0.1:12345", config)
    assert result["total"] == result["successful"] == 3
    assert result["failed"] == 0 and result["p99_ms"] is not None
    assert traffic.percentile([1, 2, 3, 4, 5], .5) == 3


def test_cli_lab_commands(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(Lab, "preflight", lambda self: {"ready": True})
    assert main(["--data-dir", str(tmp_path), "doctor", "--lab"]) == 0
    assert json.loads(capsys.readouterr().out)["lab"]["ready"]
    from kubemind_nexus.lab import workflow
    monkeypatch.setattr(workflow, "status", lambda lab: {"ready": True})
    assert main(["--data-dir", str(tmp_path), "lab", "status"]) == 0
    assert json.loads(capsys.readouterr().out)["ready"]


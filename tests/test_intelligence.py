import asyncio
import json
from datetime import timedelta
from uuid import uuid4

import httpx
import pytest

from kubemind_nexus.analysis.benchmark import aggregate
from kubemind_nexus.analysis.dataset import ResearchData, fingerprint
from kubemind_nexus.analysis.training import fit_models, fit_table, matrix, train_rows, verify_table
from kubemind_nexus.api import create_app
from kubemind_nexus.cli import main
from kubemind_nexus.config import NexusError
from kubemind_nexus.experiments.checkpoint import Dataset, load, save
from kubemind_nexus.intelligence.features import (
    FEATURES, Candidate, FeatureSet, Point, Signal, build_features, counter_rates, deviation_onsets, robust,
)
from kubemind_nexus.intelligence.graph import exclusive_time, propagation_paths, reconstruct
from kubemind_nexus.intelligence.methods import diagnose, retention_comparison, selected_method
from kubemind_nexus.intelligence.model_artifact import ModelUnavailable, envelope, read_artifact, vector
from kubemind_nexus.intelligence.ranking import rank
from kubemind_nexus.intelligence.window import AnalysisConfig, sample_traces, visible
from kubemind_nexus.investigation import investigate
from kubemind_nexus.models import Measurement, Metric, Run, Source, Span
from kubemind_nexus.replay import Snapshot
from kubemind_nexus.simulation import EPOCH, SimulationConfig, generate
from kubemind_nexus.storage import Store


@pytest.fixture
def trace_fixture():
    run = Run(run_id=uuid4(), source=Source.SYNTHETIC, created_at=EPOCH, sampling_interval_seconds=5)
    trace = uuid4()

    def span(service, start, end, kind, parent=None, peer=None, status="ok", trace_id=trace):
        left, right = (EPOCH+timedelta(milliseconds=n) for n in (start, end))
        return Span(observation_id=uuid4(), run_id=run.run_id, trace_id=trace_id, span_id=uuid4(),
                    parent_span_id=parent, service=service, namespace="fixture", operation="request",
                    start_time=left, end_time=right, event_time=right, observed_at=right,
                    source=Source.SYNTHETIC, provenance="deterministic test fixture",
                    duration_ms=float(end-start), status=status, span_kind=kind, peer_service=peer)

    a = span("a", 0, 100, "server", status="error")
    b = span("a", 10, 60, "client", a.span_id, "b", "error")
    b_server = span("b", 20, 50, "server", b.span_id, status="error")
    c = span("a", 40, 90, "client", a.span_id, "c")
    c_server = span("c", 50, 80, "server", c.span_id)
    return run, span, (a, b, b_server, c, c_server)


def test_graph_matching_overlap_origin_and_duplicate(trace_fixture):
    run, _, spans = trace_fixture
    a, b, _, c, _ = spans
    duplicate = b.model_copy(update={"observation_id": uuid4()})
    evidence = reconstruct(Snapshot(run, EPOCH+timedelta(seconds=1), (*spans, duplicate)))
    assert [(e.caller, e.callee, e.requests, e.paired_requests) for e in evidence.graph.edges] == [
        ("a", "b", 1, 1), ("a", "c", 1, 1)]
    assert evidence.graph.duplicate_spans == 1
    assert evidence.graph.complete_traces == 1
    assert exclusive_time(a, [b, c]) == pytest.approx(20)
    requests = {r.span.service: r for r in evidence.requests}
    assert requests["a"].exclusive_ms == pytest.approx(20)
    assert requests["a"].waiting_fraction == pytest.approx(.8)
    assert requests["a"].downstream_error and not requests["a"].local_error
    assert requests["b"].local_error
    assert propagation_paths(evidence.graph, "b") == (("b", "a"),)


def test_incomplete_clock_and_expired_edges(trace_fixture):
    run, span, (a, b, _, c, c_server) = trace_fixture
    orphan = span("d", 20, 40, "server", uuid4())
    snapshot = Snapshot(run, EPOCH+timedelta(seconds=1), (a, b, c, c_server, orphan))
    evidence = reconstruct(snapshot)
    assert evidence.graph.complete_traces == 0 and evidence.graph.missing_parents == 1
    assert evidence.graph.edges[0].evidence_quality == .5
    assert all(r.exclusive_ms is None for r in evidence.requests)
    assert exclusive_time(a, [span("a", 20, 110, "client", a.span_id)]) is None
    assert not reconstruct(Snapshot(run, EPOCH+timedelta(seconds=60), snapshot.observations)).graph.edges


def test_cyclic_service_paths_are_bounded(trace_fixture):
    run, span, spans = trace_fixture
    trace = uuid4()
    parent = span("b", 200, 300, "server", trace_id=trace)
    child = span("a", 210, 290, "server", parent.span_id, trace_id=trace)
    graph = reconstruct(Snapshot(run, EPOCH+timedelta(seconds=1), (*spans, parent, child))).graph
    assert propagation_paths(graph, "a") == (("a", "b"),)
    assert propagation_paths(graph, "b") == (("b", "a"),)


@pytest.fixture(scope="module")
def synthetic_snapshot():
    run, observations, _ = generate(SimulationConfig())
    return Snapshot(run, EPOCH+timedelta(seconds=590), tuple(observations))


def test_future_and_late_data_cannot_change_past(synthetic_snapshot):
    source = synthetic_snapshot
    at = EPOCH+timedelta(seconds=450)
    config = AnalysisConfig()
    before = tuple(o for o in source.observations if o.event_time <= at and o.observed_at <= at)
    snapshot = Snapshot(source.run, at, before)
    past = next(o for o in reversed(before) if isinstance(o, Metric))
    late = past.model_copy(update={"observation_id": uuid4(), "observed_at": at+timedelta(seconds=1)})
    augmented = Snapshot(source.run, at, (*source.observations, late))
    assert visible(snapshot, config) == visible(augmented, config)
    features = build_features(snapshot, config)
    assert features == build_features(augmented, config)
    assert rank(features) == rank(build_features(augmented, config))
    assert investigate(snapshot) == investigate(augmented)
    assert all(row.onset is None or row.onset <= at for row in features.candidates)


def test_irregular_windows_missing_and_counter_reset():
    def point(seconds, value):
        at = EPOCH+timedelta(seconds=seconds)
        return Point(at, at, value, ())

    config = AnalysisConfig()
    at = EPOCH+timedelta(seconds=100)
    history = [point(s, 1.) for s in (5, 10, 16, 25, 43, 58, 70)]
    recent = [point(s, 10.) for s in (86, 92, 99)]
    assert robust(history+recent, at, config, 5, 1.).score == 9.
    assert robust(history+recent[:1], at, config, 5, 1.).score is None
    rates, resets = counter_rates([point(s, v) for s, v in ((1, 1), (6, 11), (11, 2), (26, 12))], 5)
    assert [p.value for p in rates] == [2.]
    assert len(resets) == 1


def test_observed_temporal_order(trace_fixture):
    run, _, _ = trace_fixture
    config = AnalysisConfig()
    at = EPOCH+timedelta(seconds=100)
    series = {}
    for service, onset, delay in (("upstream", 60, 0), ("dependency", 45, 5)):
        series[service] = {Measurement.ERROR: [Point(EPOCH+timedelta(seconds=s),
            EPOCH+timedelta(seconds=s+delay), 10. if s >= onset else 1., ())
            for s in range(0, 101, 5)]}
    onsets = deviation_onsets(Snapshot(run, at, ()), series, {Measurement.ERROR: 1.}, config, 5)
    assert onsets["dependency"] == EPOCH+timedelta(seconds=60)
    assert onsets["upstream"] == EPOCH+timedelta(seconds=70)


def test_ranking_decomposition_ambiguity_and_healthy(trace_fixture):
    run, _, spans = trace_fixture
    at = EPOCH+timedelta(seconds=1)
    graph = reconstruct(Snapshot(run, at, spans)).graph
    values = dict.fromkeys(FEATURES, None) | {"local_resource": .8, "metric_completeness": 1.,
                "trace_completeness": 1., "graph_support": 1., "caller_impact": 1.}
    signal = Signal(score=3., historical_samples=6, recent_samples=3)
    candidate = Candidate(service="a", values=values, signals={"local_resource": signal},
                          supporting_ids={}, onset=at, latest=at, observed=True, propagation_paths=())
    second = candidate.model_copy(update={"service": "b"})
    features = FeatureSet(timestamp=at, graph=graph, candidates=(second, candidate))
    result = rank(features)
    assert result.status == "ambiguous_diagnosis" and not result.answered and result.incident_detected
    assert [s.service for s in result.suspects] == ["a", "b"]
    for suspect in result.suspects:
        assert suspect.score == pytest.approx(sum(suspect.contributions.values()))
    assert "caller_impact" not in rank(features, ablation="no_graph").suspects[0].contributions
    healthy = candidate.model_copy(update={"signals": {"local_resource": signal.model_copy(update={"score": 0.})}})
    assert rank(features.model_copy(update={"candidates": (healthy,)})).status == "healthy"
    missing = healthy.model_copy(update={"values": dict.fromkeys(FEATURES, None), "signals": {}})
    assert rank(features.model_copy(update={"candidates": (missing,)})).status == "insufficient_evidence"


def test_whole_trace_sampling_and_independent_graphs(synthetic_snapshot, tmp_path):
    snapshot = visible(synthetic_snapshot, AnalysisConfig())
    full, quarter, sparse = [sample_traces(snapshot, pct) for pct in (100, 25, 5)]
    def spans(snap):
        return {o.trace_id for o in snap.observations if isinstance(o, Span)}
    assert spans(sparse) <= spans(quarter) <= spans(full)
    assert sample_traces(snapshot, 25) == quarter
    for sampled in (quarter, sparse):
        kept = spans(sampled)
        assert sampled.observations == tuple(o for o in full.observations
                                             if not isinstance(o, Span) or o.trace_id in kept)
    empty = sample_traces(snapshot, 0)
    assert not reconstruct(empty).graph.edges
    result = retention_comparison(snapshot, tmp_path)
    assert [condition.traces for condition in result.conditions] == [len(spans(s)) for s in (full, quarter, sparse)]
    assert all(condition.diagnosis == diagnose(s, tmp_path)
               for condition, s in zip(result.conditions, (full, quarter, sparse)))


@pytest.fixture
def fixture_table():
    config = AnalysisConfig().model_dump(mode="json")
    rows = []
    for index in range(12):
        split = "train" if index < 10 else "validation" if index == 10 else "test"
        faulty = index < 8 or index >= 10
        root = "a" if index % 2 == 0 else "b"
        for service in ("a", "b", "c"):
            label = int(faulty and service == root)
            values = dict.fromkeys(FEATURES, None) | {"local_resource": float(label),
                "local_error": float(label) if index < 10 else 999., "metric_completeness": 1.}
            rows.append({"group": f"fixture-{index}", "run_id": str(index), "split": split,
                         "service": service, "family": "cpu" if index % 2 else "error",
                         "faulty": faulty, "label": label, "values": values})
    table = {"schema_version": 1, "source": "test_fixture", "seed": 42, "profile": "available",
             "config": config, "config_fingerprint": fingerprint(config), "split_fingerprint": "fixture",
             "input_fingerprint": "fixture", "content_digests": {}, "rows": rows}
    return table | {"table_fingerprint": fingerprint(table)}


def test_training_fixture_persistence_and_training_only_fit(fixture_table, tmp_path):
    with pytest.raises(ValueError, match="explicit offline fixtures"):
        fit_table(fixture_table)
    report, artifact = fit_table(fixture_table, allow_fixture=True)
    assert report["status"] == "trained" and report["grouped_cv"]["folds"] == 2
    assert len(artifact.train_run_ids) == 10
    assert artifact.logistic.means[FEATURES.index("local_error")] < 1
    assert artifact.logistic.medians[FEATURES.index("local_processing")] == 0
    rows = train_rows(fixture_table)
    lr, rf = fit_models(rows, 42)
    for method, model in (("logistic", lr), ("forest", rf)):
        expected = model.predict_proba(matrix(rows))[:, 1]
        assert [artifact.score(r["values"], method) for r in rows] == pytest.approx(expected)
        assert set(artifact.feature_effects(rows[0]["values"], method)) == set(FEATURES)
    path = tmp_path/"model.json"
    path.write_text(json.dumps(envelope(artifact)), encoding="utf-8")
    assert read_artifact(path, AnalysisConfig(), allow_fixture=True) == artifact
    with pytest.raises(ModelUnavailable, match="Fixture model"):
        read_artifact(path, AnalysisConfig())
    with pytest.raises(ModelUnavailable, match="configuration"):
        read_artifact(path, AnalysisConfig(ambiguity_margin=.3), allow_fixture=True)
    payload = envelope(artifact)
    payload["payload"]["seed"] = 99
    path.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(ModelUnavailable, match="checksum"):
        read_artifact(path, AnalysisConfig(), allow_fixture=True)


def test_group_and_shortcut_validation(fixture_table):
    with pytest.raises(ValueError, match="schema"):
        vector(fixture_table["rows"][0]["values"] | {"service": 1.})
    fixture_table["rows"][0]["split"] = "test"
    fixture_table["table_fingerprint"] = fingerprint({k: v for k,v in fixture_table.items()
                                                       if k != "table_fingerprint"})
    with pytest.raises(ValueError, match="multiple runs or partitions"):
        verify_table(fixture_table, allow_fixture=True)


def test_insufficient_independent_dataset(tmp_path, fixture_table):
    fixture_table["rows"] = fixture_table["rows"][:3]
    fixture_table["table_fingerprint"] = fingerprint({k: v for k,v in fixture_table.items()
                                                       if k != "table_fingerprint"})
    report, artifact = fit_table(fixture_table, allow_fixture=True)
    assert report["status"] == "deferred" and artifact is None
    data = ResearchData(Store(tmp_path), "available")
    with pytest.raises(NexusError, match="explicit full-profile"):
        data.require_final_dataset()


def test_checkpoint_partition_preserved_and_duplicate_run_rejected(tmp_path):
    dataset = Dataset(tmp_path, "smoke", 42)
    dataset.persist()
    dataset.split()
    path = dataset.root/"smoke-42-splits.json"
    manifest = load(path)
    case = dataset.cases[0]
    manifest["assignments"][case.key]["split"] = "validation"
    save(path, manifest)
    original = path.read_bytes()
    data = ResearchData(Store(tmp_path), "smoke")
    assert data.splits["smoke"][case.key] == "validation"
    assert path.read_bytes() == original
    run_id = str(uuid4())
    for case in dataset.cases[:2]:
        dataset.state["cases"][case.key]["attempts"] = [{"status": "valid", "run_id": run_id}]
    dataset.persist()
    with pytest.raises(NexusError, match="Duplicate run"):
        ResearchData(Store(tmp_path), "smoke")


def test_auto_method_requires_verified_validation_protocol(tmp_path):
    config = AnalysisConfig()
    directory = tmp_path/"analysis"/"v1"/"full-42"
    protocol = {"profile": "full", "seed": 42, "preferred_method": "graph", "ambiguity_margin": .18,
                "config_fingerprint": fingerprint(config.model_dump(mode="json")), "selected_on_validation": True}
    protocol["protocol_fingerprint"] = fingerprint(protocol)
    save(directory/"protocol.json", protocol)
    method, selected, fallback = selected_method(tmp_path, "full", 42, config)
    assert method == "graph" and selected["ambiguity_margin"] == .18 and fallback is None
    protocol["ambiguity_margin"] = 0.
    save(directory/"protocol.json", protocol)
    assert selected_method(tmp_path, "full", 42, config)[2]


def test_evaluation_counts_misses_as_zero():
    template = {"healthy_alerts": 0, "healthy_seconds": 60, "candidate_count": 3,
                "latency_ms": 10., "peak_python_bytes": 100}
    rows = [template | {"root": "b", "ranking": ["a", "b"], "first_anomaly_seconds": 5.},
            template | {"root": "b", "ranking": [], "first_anomaly_seconds": 10.},
            template | {"root": None, "ranking": [], "first_anomaly_seconds": None}]
    metrics = aggregate(rows)
    assert metrics["top1"] == 0 and metrics["top2"] == .5 and metrics["mrr"] == .25
    assert metrics["anomaly_detection_coverage"] == 1 and metrics["diagnostic_coverage"] == .5


def test_cli_api_label_blind_and_fallback(tmp_path, synthetic_snapshot, capsys):
    snapshot = synthetic_snapshot
    store = Store(tmp_path)
    store.ingest(snapshot.run, snapshot.observations)
    run = str(snapshot.run.run_id)
    at = snapshot.at.isoformat()
    assert main(["--data-dir", str(tmp_path), "analysis", "graph", run, "--at", at]) == 0
    cli_graph = json.loads(capsys.readouterr().out)

    async def check():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=create_app(tmp_path)),
                                     base_url="http://test") as client:
            path = f"/api/v1/runs/{run}"
            for endpoint in ("graph", "features", "localization", "localization/compare", "localization/retention"):
                response = await client.get(f"{path}/{endpoint}", params={"at": at, "method": "logistic"})
                assert response.status_code == 200, response.text
                body = response.json()
                assert all(f'"{key}"' not in response.text for key in
                           ("root_service", "scenario", "intervention_start", "label", "recording"))
                if endpoint == "graph":
                    assert body == cli_graph
                if endpoint == "localization":
                    assert body["method_requested"] == "logistic" and body["method"] == "graph"
                    assert body["fallback_reason"]
                if endpoint == "localization/retention":
                    assert [c["percent"] for c in body["conditions"]] == [100, 25, 5]

    asyncio.run(check())

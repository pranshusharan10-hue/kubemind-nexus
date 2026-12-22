"""Label-blind public investigation and method comparison entry points."""
import gzip
import json
from datetime import timedelta
from pathlib import Path

from ..investigation import investigate
from ..models import Contract, Span
from ..replay import Snapshot
from ..storage import digest, encode
from .features import build_features
from .model_artifact import MODEL_PROFILES, ModelUnavailable, envelope, hash_json, load_model, read_json
from .ranking import Diagnosis, METHODS, RankedSuspect, rank
from .window import AnalysisConfig, sample_traces, visible


def timeline_times(snapshot, config):
    start = max(snapshot.run.created_at, snapshot.at-timedelta(seconds=config.lookback_seconds))
    at = start
    while at < snapshot.at:
        yield at
        at += timedelta(seconds=5)
    yield snapshot.at


def baseline_history(snapshot, config):
    """The Phase 3 exact-horizon five-second baseline protocol."""
    snapshot = visible(snapshot, config)
    history = []
    first = {}
    for at in timeline_times(snapshot, config):
        result = investigate(visible(snapshot, config, at))
        history.append((at, result))
        for suspect in result.suspects:
            first.setdefault(suspect.service, (at, suspect))
    return first, history


def baseline_diagnosis(snapshot, config, method, eligible=None, history=None):
    snapshot = visible(snapshot, config)
    if method == "severity":
        result = investigate(snapshot)
        ordered = [(suspect, None) for suspect in result.suspects]
    elif method == "earliest":
        first, timeline = history or baseline_history(snapshot, config)
        result = timeline[-1][1]
        ordered = [(first[name][1], first[name][0])
                   for name in sorted(first, key=lambda name: (first[name][0], name))]
    else:
        raise ValueError("Unknown statistical baseline")
    eligible = eligible or tuple(sorted({o.service for o in snapshot.observations}))
    suspects = []
    for item, onset in ordered:
        if item.service not in eligible:
            continue
        position = len(suspects)+1
        score = item.severity if method == "severity" else 1/position
        ids = tuple(dict.fromkeys(i for f in item.findings for i in f.observation_ids))
        suspects.append(RankedSuspect(service=item.service, position=position, score=score,
                        anomaly_severity=item.severity, evidence_completeness=result.evidence_completeness,
                        contributions={"sustained_severity" if method == "severity"
                                       else "first_observed_rank": score},
                        features={}, supporting_observation_ids=ids, contrary_observation_ids=(),
                        contrary_evidence=(), onset=onset,
                        latest_observation=max((f.timestamp for f in item.findings), default=None),
                        potentially_affected_services=(), propagation_paths=(),
                        diagnostic_checks=("Inspect sustained metric deviations.",)))
    answered = bool(suspects)
    status = ("ranked_likely_cause" if answered else "healthy" if result.status == "healthy"
              else "insufficient_evidence")
    return Diagnosis(timestamp=snapshot.at, method_requested=method, method=method,
                     status=status, incident_detected=answered, answered=answered,
                     eligible_services=eligible, suspects=tuple(suspects),
                     evidence_completeness=result.evidence_completeness,
                     score_gap=suspects[0].score-suspects[1].score if len(suspects)>1 else None,
                     summary=(f"{suspects[0].service} ranks first by {method}."
                              if answered else "No ranked sustained anomaly at the selected time."),
                     limitations=("Statistical association does not establish origin or causation.",))


def selected_method(root, profile, seed, config):
    if profile not in MODEL_PROFILES:
        raise ValueError("Unknown model profile")
    try:
        protocol = read_json(root/"analysis"/"v1"/f"{profile}-{seed}"/"protocol.json")
        if (protocol["protocol_fingerprint"] != hash_json(
                {k: v for k, v in protocol.items() if k != "protocol_fingerprint"})
                or protocol["config_fingerprint"] != hash_json(config.model_dump(mode="json"))
                or protocol["profile"] != profile or protocol["seed"] != seed
                or not 0 <= protocol["ambiguity_margin"] <= 1
                or protocol["preferred_method"] not in METHODS or not protocol["selected_on_validation"]):
            raise ValueError("Incompatible development protocol")
        return protocol["preferred_method"], protocol, None
    except (OSError, KeyError, TypeError, ValueError):
        return "graph", None, "No compatible development-selected method; using explainable graph ranking."


def diagnose(snapshot: Snapshot, root: Path, method="graph", config=AnalysisConfig(),
             model_profile="full", model_seed=42, *, features=None, ablation="full") -> Diagnosis:
    if method not in (*METHODS, "auto"):
        raise ValueError("Unknown investigation method")
    requested = method
    fallback = None
    protocol = None
    policy = config
    snapshot = visible(snapshot, config)
    if method == "auto":
        method, protocol, fallback = selected_method(root, model_profile, model_seed, config)
        if protocol:
            policy = config.model_copy(update={"ambiguity_margin": protocol["ambiguity_margin"]})
    features = features or build_features(snapshot, config)
    eligible = tuple(n.service for n in features.graph.nodes)
    if method in ("severity", "earliest"):
        return baseline_diagnosis(snapshot, config, method, eligible).model_copy(
            update={"method_requested": requested, "fallback_reason": fallback})
    if method != "graph":
        try:
            model = load_model(root, model_profile, model_seed, config)
            if protocol and envelope(model)["sha256"] != protocol["model_sha256"]:
                raise ModelUnavailable("Model differs from frozen validation selection")
            if str(snapshot.run.run_id) in model.train_run_ids:
                raise ModelUnavailable("This run belongs to the training dataset")
            learned = {row.service: model.score(row.values, method) for row in features.candidates}
            effects = {row.service: model.feature_effects(row.values, method) for row in features.candidates}
            return rank(features, policy, method=method, learned=learned, model_effects=effects, requested=requested,
                        fallback_reason=fallback, ablation=ablation)
        except ModelUnavailable as exc:
            fallback = f"Compatible independent model unavailable ({exc}); using graph ranking."
            policy = config
    return rank(features, policy, requested=requested, fallback_reason=fallback, ablation=ablation)


class Comparison(Contract):
    schema_version: int = 1
    results: tuple[Diagnosis, ...]


def compare(snapshot, root, config=AnalysisConfig(), model_profile="full", model_seed=42):
    snapshot = visible(snapshot, config)
    features = build_features(snapshot, config)
    return Comparison(results=tuple(diagnose(snapshot, root, method, config, model_profile,
                                             model_seed, features=features) for method in METHODS))


def telemetry_sizes(snapshot):
    spans = [item for item in snapshot.observations if isinstance(item, Span)]
    payload = encode(snapshot.observations)
    header = json.dumps({"bundle_version": 1, "run": snapshot.run.model_dump(mode="json"),
                         "sha256": digest(payload)}).encode()+b"\n"
    return {"traces": len({span.trace_id for span in spans}), "spans": len(spans),
            "serialized_trace_bytes": len(encode(spans)),
            "compressed_bundle_bytes": len(gzip.compress(header+payload, mtime=0))}


class RetentionCondition(Contract):
    percent: int
    seed: int
    traces: int
    spans: int
    serialized_trace_bytes: int
    compressed_bundle_bytes: int
    diagnosis: Diagnosis


class RetentionComparison(Contract):
    schema_version: int = 1
    conditions: tuple[RetentionCondition, ...]


def retention_comparison(snapshot, root, config=AnalysisConfig(), seed=42, method="graph",
                         model_profile="full", model_seed=42):
    snapshot = visible(snapshot, config)
    conditions = []
    for percent in (100, 25, 5):
        retained = sample_traces(snapshot, percent, seed)
        # Never reuse the full-fidelity graph or candidate features.
        conditions.append(RetentionCondition(percent=percent, seed=seed,
            diagnosis=diagnose(retained, root, method, config, model_profile, model_seed),
            **telemetry_sizes(retained)))
    return RetentionComparison(conditions=tuple(conditions))


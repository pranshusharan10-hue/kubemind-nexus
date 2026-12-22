"""Windowed, robust candidate evidence. No evaluator metadata is imported."""
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta
from statistics import median, mean
from uuid import UUID

from ..anomaly import FLOORS, PROCESS_FLOORS
from ..models import Contract, DeploymentChange, Measurement, Metric, Service, Source
from ..replay import Snapshot
from .graph import ServiceGraph, propagation_paths, reconstruct
from .window import AnalysisConfig, recent_seconds, visible

FEATURE_SCHEMA = 1
FEATURES = (
    "local_resource", "symptom", "local_processing", "local_error", "downstream_error",
    "waiting_increase", "incoming_latency", "caller_impact", "affected_ancestors",
    "path_consistency", "temporal_precedence", "deployment_change", "throughput_drop",
    "counter_reset", "metric_completeness", "trace_completeness", "graph_support",
)


@dataclass(frozen=True)
class Point:
    at: datetime
    observed: datetime
    value: float
    ids: tuple[UUID, ...]


class Signal(Contract):
    score: float | None
    historical_samples: int
    recent_samples: int
    historical_median: float | None = None
    recent_median: float | None = None
    evidence: tuple[UUID, ...] = ()
    latest: datetime | None = None


class Candidate(Contract):
    service: str
    values: dict[str, float | None]
    signals: dict[str, Signal]
    supporting_ids: dict[str, tuple[UUID, ...]]
    onset: datetime | None
    latest: datetime | None
    observed: bool
    propagation_paths: tuple[tuple[str, ...], ...]


class FeatureSet(Contract):
    schema_version: int = FEATURE_SCHEMA
    timestamp: datetime
    graph: ServiceGraph
    candidates: tuple[Candidate, ...]


def robust(points, at, config, cadence, floor, *, aggregate=False, reverse=False):
    start = at-timedelta(seconds=config.lookback_seconds)
    boundary = at-timedelta(seconds=recent_seconds(config, cadence))
    buckets = defaultdict(list)
    for p in points:
        if start <= p.at <= at and p.observed <= at:
            buckets[int(p.at.timestamp()//cadence)].append(p)
    values = []
    for bucket in buckets.values():
        latest = max(bucket, key=lambda p: (p.at, p.observed))
        if aggregate:
            latest = Point(latest.at, max(p.observed for p in bucket),
                           mean(p.value for p in bucket), tuple(i for p in bucket for i in p.ids))
        values.append(latest)
    history = sorted([p for p in values if p.at <= boundary], key=lambda p: p.at)
    recent = sorted([p for p in values if p.at > boundary], key=lambda p: p.at)
    base = median(p.value for p in history) if history else None
    current = median(p.value for p in recent) if recent else None
    tail = recent[-config.sustained_samples:]
    sufficient = (len(history) >= config.minimum_history and len(tail) == config.sustained_samples
                  and at-tail[-1].at <= timedelta(seconds=2*cadence)
                  and tail[-1].at-tail[0].at <= timedelta(seconds=(config.sustained_samples+1)*cadence))
    score = None
    if sufficient:
        mad = median(abs(p.value-base) for p in history)
        threshold = max(5*1.4826*mad, abs(base)*.15, floor)
        score = max(0., min((base-p.value if reverse else p.value-base)/threshold for p in tail))
    ids = tuple(dict.fromkeys(i for p in history[-5:]+tail for i in p.ids))[:24]
    return Signal(score=score, historical_samples=len(history), recent_samples=len(recent),
                  historical_median=base, recent_median=current, evidence=ids,
                  latest=recent[-1].at if recent else None)


def counter_rates(points, cadence):
    # Prometheus rate() is preferred. A raw cumulative fallback never treats
    # reset discontinuities as negative throughput or interpolates missing gaps.
    unique = {p.at: p for p in sorted(points, key=lambda p: (p.at, p.observed))}
    ordered = list(unique.values())
    result, resets = [], []
    for before, after in zip(ordered, ordered[1:]):
        elapsed = (after.at-before.at).total_seconds()
        if after.value < before.value:
            resets.append(after)
        elif 0 < elapsed <= 2*cadence:
            result.append(Point(after.at, max(after.observed, before.observed),
                                (after.value-before.value)/elapsed, before.ids+after.ids))
    return result, resets


def normalized(score):
    return None if score is None else min(1., max(0., score)/4)


def max_available(values):
    values = [value for value in values if value is not None]
    return max(values) if values else None


def metric_inputs(snapshot):
    series = defaultdict(lambda: defaultdict(list))
    revisions = defaultdict(list)
    changes = defaultdict(list)
    for item in snapshot.observations:
        if isinstance(item, Metric):
            series[item.service][item.measurement].append(
                Point(item.event_time, item.observed_at, item.value, (item.observation_id,)))
        elif isinstance(item, Service) and item.workload and item.workload.revision:
            revisions[item.service].append((item.event_time, item.workload.revision, item.observation_id, item.observed_at))
        elif isinstance(item, DeploymentChange):
            changes[item.service].append((item.event_time, item.observation_id))
    return series, revisions, changes


def deviation_onsets(snapshot, series, floors, config, cadence):
    """First sustained metric change, recomputed as evidence arrived at each time."""
    start = max(snapshot.run.created_at, snapshot.at-timedelta(seconds=config.lookback_seconds))
    onsets = {}
    at = start
    while at <= snapshot.at:
        for service, metrics in series.items():
            if service in onsets:
                continue
            if any((robust(metrics.get(measurement, []), at, config, cadence, floor).score or 0) >= 1
                   for measurement, floor in floors.items()):
                onsets[service] = at
        at += timedelta(seconds=cadence)
    return onsets


def build_features(snapshot: Snapshot, config: AnalysisConfig = AnalysisConfig()) -> FeatureSet:
    snapshot = visible(snapshot, config)
    cadence = snapshot.run.sampling_interval_seconds
    trace = reconstruct(snapshot, config)
    series, revisions, changes = metric_inputs(snapshot)
    floors = PROCESS_FLOORS if snapshot.run.source == Source.LOCAL_KUBERNETES else FLOORS
    onsets = deviation_onsets(snapshot, series, floors, config, cadence)
    recent_cutoff = snapshot.at-timedelta(seconds=recent_seconds(config, cadence))
    requests = defaultdict(list)
    for request in trace.requests:
        requests[request.span.service].append(request)
    rows = {}
    for node in trace.graph.nodes:
        service = node.service
        signals = {}
        values = dict.fromkeys(FEATURES)
        support = {}
        metrics = series.get(service, {})
        for measurement, floor in floors.items():
            signals[measurement.value] = robust(metrics.get(measurement, []), snapshot.at, config, cadence, floor)
        resource = [signals[m.value] for m in floors if m not in (Measurement.ERROR, Measurement.LATENCY)]
        symptoms = [signals[m.value] for m in (Measurement.ERROR, Measurement.LATENCY)]
        values["local_resource"] = normalized(max_available(s.score for s in resource))
        values["symptom"] = normalized(max_available(s.score for s in symptoms))
        support["local_resource"] = tuple(i for s in resource for i in s.evidence)[:24]
        support["symptom"] = tuple(i for s in symptoms for i in s.evidence)[:24]
        values["metric_completeness"] = sum(s.score is not None for s in signals.values())/len(floors)
        rate = metrics.get(Measurement.THROUGHPUT, [])
        fallback, resets = counter_rates(metrics.get(Measurement.REQUEST_COUNT, []), cadence)
        rate_signal = robust(rate or fallback, snapshot.at, config, cadence, 1., reverse=True)
        signals["throughput_drop"] = rate_signal
        values["throughput_drop"] = normalized(rate_signal.score)
        values["counter_reset"] = (float(any(p.at >= recent_cutoff for p in resets))
                                   if metrics.get(Measurement.REQUEST_COUNT) else None)
        support["counter_reset"] = tuple(i for p in resets if p.at >= recent_cutoff for i in p.ids)[:24]

        for name, attr, floor in (
            ("local_processing", "exclusive_ms", 2.),
            ("local_error", "local_error", .015),
            ("downstream_error", "downstream_error", .015),
            ("waiting_increase", "waiting_fraction", .05),
        ):
            points = [Point(r.span.end_time, r.span.observed_at, float(getattr(r, attr)), r.supporting_ids)
                      for r in requests[service] if getattr(r, attr) is not None]
            sig = robust(points, snapshot.at, config, cadence, floor, aggregate=True)
            signals[name] = sig
            values[name] = normalized(sig.score)
            support[name] = sig.evidence
        available = [r for r in requests[service] if r.span.end_time >= recent_cutoff]
        values["trace_completeness"] = (sum(not r.uncertain for r in available)/len(available)
                                       * sum(signals[n].score is not None for n in
                                             ("local_processing", "local_error", "downstream_error",
                                              "waiting_increase"))/4 if available else 0.)
        observed_changes = list(changes[service])
        ordered = sorted(revisions[service])
        for previous, current in zip(ordered, ordered[1:]):
            if previous[1] != current[1]:
                observed_changes.append((current[0], current[2]))
        recent_changes = [i for t, i in observed_changes if t >= snapshot.at-timedelta(seconds=config.graph_seconds)]
        values["deployment_change"] = 1. if recent_changes else 0. if len(ordered) >= 2 else None
        support["deployment_change"] = tuple(recent_changes[:12])
        rows[service] = (values, signals, support, node)

    affected = {name for name, (v, sig, _, _) in rows.items()
                if any((sig[k].score or 0) >= 1 for k in sig if k != "throughput_drop")}
    candidates = []
    for service, (values, signals, support, node) in rows.items():
        incoming = [e for e in trace.graph.edges if e.callee == service]
        adjacent = [e for e in trace.graph.edges if service in (e.caller, e.callee)]
        paths = propagation_paths(trace.graph, service, affected)
        values["incoming_latency"] = normalized(max_available(e.latency_deviation for e in incoming))
        values["caller_impact"] = (sum(e.caller in affected for e in incoming)/len(incoming) if incoming else None)
        values["affected_ancestors"] = (len(paths)/max(1, len(rows)-1) if adjacent else None)
        values["graph_support"] = mean(e.evidence_quality for e in adjacent) if adjacent else 0.
        local_errors = {r.span.trace_id for r in requests[service] if r.local_error and r.span.end_time >= recent_cutoff}
        upstream_errors = {c.trace_id for c in trace.calls if c.callee == service and c.error and c.at >= recent_cutoff}
        # Agreement across distinct requests, not across duplicated spans.
        values["path_consistency"] = (len(local_errors & upstream_errors)/len(upstream_errors)
                                      if upstream_errors else None)
        relative = []
        for edge in incoming:
            if service in onsets and edge.caller in onsets:
                delta = (onsets[edge.caller]-onsets[service]).total_seconds()
                relative.append(1. if delta >= cadence else .5 if abs(delta)<cadence else 0.)
        values["temporal_precedence"] = mean(relative) if relative else None
        edge_ids = tuple(dict.fromkeys(i for edge in incoming for i in edge.observation_ids))[:24]
        for name in ("incoming_latency", "caller_impact", "affected_ancestors", "path_consistency",
                     "temporal_precedence", "graph_support"):
            support[name] = edge_ids
        candidates.append(Candidate(service=service, values=values, signals=signals,
                                     supporting_ids=support, onset=onsets.get(service),
                                     latest=node.latest_observation, observed=node.observed,
                                     propagation_paths=paths))
    return FeatureSet(timestamp=snapshot.at, graph=trace.graph, candidates=tuple(candidates))


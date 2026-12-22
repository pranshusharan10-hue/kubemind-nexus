"""Predeclared validity criteria independent of localization results."""
from collections import Counter
from datetime import datetime
from statistics import median

from ..models import Measurement, Metric, Service, Source, Span
from ..lab.tracing import relationships


def phase_items(items, bounds):
    start, end = map(datetime.fromisoformat, bounds)
    return [item for item in items if start <= item.event_time <= end]


def summary(items, service):
    spans = [s for s in items if isinstance(s, Span) and s.service == service
             and s.span_kind == "server"]
    errors = sum(s.status == "error" or (s.http_status or 200) >= 400 for s in spans)
    result = {"requests": len(spans), "errors": errors,
              "error_rate": errors / len(spans) if spans else None,
              "median_ms": median(s.duration_ms for s in spans) if spans else None}
    for name, measurement in (("cpu", Measurement.PROCESS_CPU), ("rss", Measurement.PROCESS_RSS)):
        values = [m.value for m in items if isinstance(m, Metric) and m.service == service
                  and m.measurement == measurement]
        result[f"{name}_samples"] = len(values)
        result[f"{name}_median"] = median(values) if values else None
        result[f"{name}_max"] = max(values) if values else None
    return result


def assess(case, run, items, attempt):
    if run.source != Source.LOCAL_KUBERNETES or run.recording is None:
        return "invalid", ["Expected a real recorded run"], {}
    if not attempt.get("recovered"):
        return "recovery_failed", ["Recovery checks failed"], {}
    if case.root and not attempt.get("applied"):
        return "intervention_failed", ["No confirmed intervention"], {}
    if not all(name in attempt.get("windows", {}) for name in ("baseline", "incident", "recovery")):
        return "interrupted", ["Missing observation window"], {}
    if case.root and attempt.get("intervention_start") and attempt.get("intervention_end"):
        start, end = (datetime.fromisoformat(attempt[k]) for k in
                      ("intervention_start", "intervention_end"))
        active_from, active_until = map(datetime.fromisoformat, attempt["windows"]["incident"])
        if not start <= active_from <= active_until <= end:
            return "intervention_failed", ["Confirmed intervention did not cover incident window"], {}
    service = case.root or "gateway"
    phases = {name: phase_items(items, window) for name, window in attempt["windows"].items()}
    summaries = {name: summary(points, service) for name, points in phases.items()}
    before, during, after = (summaries[n] for n in ("baseline", "incident", "recovery"))
    complete = {name: relationships([s for s in points if isinstance(s, Span)])[1]
                for name, points in phases.items()}
    evidence = {"service": service, "phases": summaries, "complete_traces": complete,
                "counts": dict(Counter(i.kind for i in items)), "sources": {
                    key: val.observations for key, val in run.recording.streams.items()}}
    if len({i.observation_id for i in items}) != len(items):
        return "invalid", ["Duplicate observation IDs"], evidence
    if (before["requests"] < 10 or during["requests"] < 10 or after["requests"] < 10
            or before["cpu_samples"] < 7 or during["cpu_samples"] < 4
            or after["cpu_samples"] < 4 or not complete["baseline"] or not complete["recovery"]):
        return "insufficient_observations", ["Insufficient phase samples or complete traces"], evidence
    if run.recording.status != "complete":
        return "limited_telemetry", ["Recorder reported incomplete sources"], evidence
    if before["error_rate"] > .02 or after["error_rate"] > .02:
        return "recovery_failed", ["Baseline or recovery error fraction exceeded 2%"], evidence
    if after["median_ms"] > before["median_ms"] + 100:
        return "recovery_failed", ["Recovery median remained elevated"], evidence
    if case.family == "memory" and after["rss_median"] > before["rss_median"] + 8*1024*1024:
        return "recovery_failed", ["Resident memory remained elevated"], evidence
    if case.family in ("revision", "rollout", "distractor"):
        target = "payment" if case.family == "distractor" else case.target
        revision = (attempt.get("distractor") if case.family == "distractor"
                    else attempt.get("rollout")) or {}
        observed = {item.workload.revision for item in phases["incident"]
                    if isinstance(item, Service) and item.service == target and item.workload}
        if not revision.get("revision") or revision["revision"] not in observed:
            return "insufficient_observations", ["Updated deployment revision was not recorded"], evidence
    if case.family in ("latency", "revision", "distractor"):
        impact = during["median_ms"] >= before["median_ms"] + 50
    elif case.family == "errors":
        impact = during["error_rate"] >= before["error_rate"] + .1
    elif case.family == "cpu":
        impact = during["cpu_max"] >= before["cpu_median"] + .02
    elif case.family == "memory":
        impact = during["rss_max"] >= before["rss_median"] + 8*1024*1024
    else:
        impact = during["error_rate"] <= .02
    if not impact:
        return "intervention_failed" if case.root else "invalid", ["Predeclared impact/control criterion failed"], evidence
    return "valid", [], evidence


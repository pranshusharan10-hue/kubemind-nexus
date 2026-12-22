"""Predeclared validity criteria independent of localization results."""
from collections import Counter
from datetime import datetime
from statistics import median

from ..models import Measurement, Metric, Service, Source, Span
from ..lab.tracing import relationships


def phase_items(items, bounds, *, whole_spans=False):
    start, end = map(datetime.fromisoformat, bounds)
    return [item for item in items if start <= item.event_time <= end
            and (not whole_spans or not isinstance(item, Span) or item.start_time >= start)]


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
    recovery_reasons = list(attempt.get("recovery_check", {}).get("issues", []))
    verification = attempt.get("recovery_verification")
    if verification and verification.get("failure"):
        recovery_reasons.append(verification["failure"])
    if not all(attempt.get("windows", {}).get(name) and all(attempt["windows"][name])
               for name in ("baseline", "incident", "recovery")):
        if not attempt.get("recovered"):
            return "recovery_failed", recovery_reasons or ["Recovery checks failed"], {}
        if case.root and not attempt.get("applied"):
            return "intervention_failed", ["No confirmed intervention"], {}
        return "interrupted", ["Missing observation window"], {}
    service = case.root or "gateway"
    phases = {name: phase_items(items, window, whole_spans=verification is not None)
              for name, window in attempt["windows"].items()}
    summaries = {name: summary(points, service) for name, points in phases.items()}
    before, during, after = (summaries[n] for n in ("baseline", "incident", "recovery"))
    complete = {name: relationships([s for s in points if isinstance(s, Span)])[1]
                for name, points in phases.items()}
    evidence = {"service": service, "phases": summaries, "complete_traces": complete,
                "counts": dict(Counter(i.kind for i in items)), "sources": {
                    key: val.observations for key, val in run.recording.streams.items()}}
    evidence["gateway_phases"] = {name: summary(points, "gateway") for name, points in phases.items()}
    if not attempt.get("recovered"):
        return "recovery_failed", recovery_reasons or ["Recovery checks failed"], evidence
    if case.root and not attempt.get("applied"):
        return "intervention_failed", ["No confirmed intervention"], evidence
    if case.root and attempt.get("intervention_start") and attempt.get("intervention_end"):
        start, end = (datetime.fromisoformat(attempt[k]) for k in
                      ("intervention_start", "intervention_end"))
        active_from, active_until = map(datetime.fromisoformat, attempt["windows"]["incident"])
        if not start <= active_from <= active_until <= end:
            return "intervention_failed", ["Confirmed intervention did not cover incident window"], evidence
    if len({i.observation_id for i in items}) != len(items):
        return "invalid", ["Duplicate observation IDs"], evidence
    if (before["requests"] < 10 or during["requests"] < 10 or after["requests"] < 10
            or before["cpu_samples"] < 7 or during["cpu_samples"] < 4
            or after["cpu_samples"] < 4 or not complete["baseline"] or not complete["recovery"]):
        return "insufficient_observations", ["Insufficient phase samples or complete traces"], evidence
    if run.recording.status != "complete" and verification is None:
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
        # New captures carry explicit recovery verification. Historical checkpoints
        # retain the criteria in force when they were collected.
        if verification is not None:
            restored = verification.get("rollback") or {}
            gate = verification.get("stabilization") or {}
            if (not restored.get("template_verified") or not restored.get("restored_revision")
                    or restored["restored_revision"] == revision["revision"]
                    or not gate.get("passed") or not gate.get("checks")):
                return "recovery_failed", ["Rollback or stabilization was not verified"], evidence
            check = gate["checks"][-1]
            recovery_start = datetime.fromisoformat(attempt["windows"]["recovery"][0])
            clean_start, clean_end = map(datetime.fromisoformat, check["window"])
            if (not check.get("freshness", {}).get("ready") or check.get("issues")
                    or check["traffic"]["duration_seconds"] < gate["required_clean_seconds"]
                    or clean_end < clean_start
                    or recovery_start < clean_end
                    or recovery_start < datetime.fromisoformat(gate["verified_at"])):
                return "recovery_failed", ["Recovery window preceded fresh stabilization"], evidence
            ready_samples = [item for item in phases["recovery"] if isinstance(item, Service)
                             and item.service == target and item.workload and item.workload.ready
                             and item.workload.phase == "Running"
                             and item.workload.revision == restored["restored_revision"]]
            counts = {f"{name}:{measurement.value}": sum(
                isinstance(item, Metric) and item.service == name
                and item.measurement == measurement and item.source == Source.PROMETHEUS
                for item in phases["recovery"])
                for name in sorted({target, "gateway"})
                for measurement in (Measurement.ERROR, Measurement.LATENCY)}
            evidence["recovery_metrics"] = counts
            evidence["restored_ready_samples"] = len(ready_samples)
            if len(ready_samples) < 4 or any(count < 4 for count in counts.values()):
                return "insufficient_observations", ["Missing fresh restored-workload recovery observations"], evidence
            gateway_before = evidence["gateway_phases"]["baseline"]
            gateway_after = evidence["gateway_phases"]["recovery"]
            if (gateway_after["requests"] < 10 or gateway_before["requests"] < 10
                    or gateway_after["error_rate"] > .02
                    or gateway_after["median_ms"] > gateway_before["median_ms"] + 100):
                return "recovery_failed", ["Gateway traces did not confirm healthy recovery"], evidence
            evidence["recovery_verified"] = True
            # A clean measured recovery is independent from the completeness of
            # the entire capture. Preserve the strict source-quality requirement
            # even when a scrape was lost during a deliberate rollout.
            evidence["recording_status"] = run.recording.status
    if run.recording.status != "complete":
        return "limited_telemetry", ["Recorder reported incomplete sources"], evidence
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


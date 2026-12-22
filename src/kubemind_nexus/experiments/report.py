"""Blinded, fixed-horizon evaluation on independent real runs."""
from datetime import datetime, timedelta
from math import isfinite
from statistics import mean
from time import perf_counter
from uuid import UUID

from ..investigation import investigate
from ..config import NexusError
from ..models import Source
from ..replay import Replay, Snapshot
from .checkpoint import save, valid_attempt
from .quality import assess


def predictions(snapshot: Snapshot, interval: int = 5):
    """Both rankings see identical telemetry, including its availability timestamps."""
    started = perf_counter()
    first_seen = {}
    alerts = []
    at = max(snapshot.run.created_at, snapshot.at-timedelta(seconds=120))
    while at < snapshot.at:
        visible = tuple(o for o in snapshot.observations if o.event_time <= at and o.observed_at <= at)
        result = investigate(Snapshot(snapshot.run, at, visible))
        suspects = [s.service for s in result.suspects]
        if suspects:
            alerts.append(at)
        for service in suspects:
            first_seen.setdefault(service, at)
        at += timedelta(seconds=interval)
    severity_started = perf_counter()
    last = investigate(snapshot)
    severity_ms = (perf_counter()-severity_started)*1000
    final_suspects = [s.service for s in last.suspects]
    # Include the exact horizon even when it lies between the five-second ticks.
    if final_suspects:
        alerts.append(snapshot.at)
    for service in final_suspects:
        first_seen.setdefault(service, snapshot.at)
    return {"severity": final_suspects,
            "earliest": sorted(first_seen, key=lambda service: (first_seen[service], service)),
            "alerts": alerts, "earliest_execution_ms": (perf_counter()-started)*1000,
            "severity_execution_ms": severity_ms}


def validate(store, dataset):
    results = []
    for case in dataset.cases:
        for attempt in dataset.state["cases"][case.key]["attempts"]:
            if attempt["status"] not in ("valid", "limited_telemetry", "insufficient_observations",
                                         "intervention_failed", "invalid", "recovery_failed"):
                continue
            try:
                run = store.run(UUID(attempt["run_id"]))
                items = store.query(run.run_id)
                status, reasons, evidence = assess(case, run, items, attempt)
                result = {"run_id": attempt["run_id"], "status": status, "reasons": reasons,
                          "matches_checkpoint": status == attempt["status"]}
                if status == "recovery_failed":
                    result["evidence"] = evidence
                results.append(result)
            except (ValueError, OSError, RuntimeError, NexusError) as exc:
                results.append({"run_id": attempt["run_id"], "status": "invalid", "reasons": [str(exc)]})
    return {"counts": dataset.counts(), "checks": results}


def aggregate(rows, method):
    faulty = [row for row in rows if row["root"]]
    healthy = [row for row in rows if not row["root"]]
    ranks = [row[method].index(row["root"])+1 if row["root"] in row[method] else 0 for row in faulty]
    count = len(faulty)
    diagnosed = [row for row in faulty if row[method]]
    detected = len(diagnosed)
    top1 = sum(rank == 1 for rank in ranks)
    top3 = sum(0 < rank <= 3 for rank in ranks)
    hours = sum(row["healthy_seconds"] for row in healthy)/3600
    def alert_time(row):
        delay = row.get("first_post_onset_anomaly_seconds", row.get("detection_seconds"))
        return delay if delay is not None and isfinite(delay) and delay >= 0 else None

    # An observable anomaly can vanish before the diagnosis horizon. Measure
    # anomaly detection independently of whether the ranking is still available.
    anomaly_times = [delay for row in faulty if (delay := alert_time(row)) is not None]
    diagnosed_times = [delay for row in diagnosed if (delay := alert_time(row)) is not None]
    anomaly_detected = len(anomaly_times)
    return {"faulty_count": count, "healthy_count": len(healthy), "top1_correct": top1,
            "top3_correct": top3, "top1": top1/count if count else None,
            "top3": top3/count if count else None,
            "mrr": sum(1/rank if rank else 0 for rank in ranks)/count if count else None,
            "conditional_top1": top1/detected if detected else None,
            "detected": detected, "detection_coverage": detected/count if count else None,
            "abstention_rate": (count-detected)/count if count else None,
            "missed_incidents": count-detected,
            "diagnoses_available": detected, "diagnosis_coverage": detected/count if count else None,
            "diagnostic_misses": count-detected,
            "anomaly_detected": anomaly_detected,
            "anomaly_detection_coverage": anomaly_detected/count if count else None,
            "anomaly_misses": count-anomaly_detected,
            "mean_first_anomaly_detection_seconds": mean(anomaly_times) if anomaly_times else None,
            "timed_diagnoses": len(diagnosed_times),
            "healthy_alert_episodes": sum(row["healthy_alerts"] for row in healthy),
            "healthy_hours": hours, "false_alerts_per_healthy_hour":
                sum(row["healthy_alerts"] for row in healthy)/hours if hours else None,
            "mean_first_detection_seconds": mean(diagnosed_times) if diagnosed_times else None,
            "mean_execution_ms": mean(row[f"{method}_execution_ms"] for row in rows) if rows else None}


def evaluate(store, dataset, split="development"):
    assignments = dataset.split()
    rows = []
    for case in dataset.cases:
        assignment = assignments[case.key]["split"]
        if (split == "test") != (assignment == "test"):
            continue
        valid = valid_attempt(dataset.state["cases"][case.key])
        if not valid:
            continue
        run = store.run(UUID(valid["run_id"]))
        if run.source != Source.LOCAL_KUBERNETES:
            continue
        onset = datetime.fromisoformat(valid["intervention_start"])
        horizon = min(onset+timedelta(seconds=25), datetime.fromisoformat(valid["intervention_end"]))
        snapshot = Replay(store, run.run_id, horizon).snapshot(window_seconds=120)
        result = predictions(snapshot)
        alerts = result.pop("alerts")
        after = [a for a in alerts if a >= onset]
        episodes = sum(i == 0 or (alert-alerts[i-1]).total_seconds() > 5
                       for i, alert in enumerate(alerts))
        delay = (after[0]-onset).total_seconds() if after else None
        rows.append({"run_id": str(run.run_id), "family": case.family, "root": case.root,
                     "traffic": case.traffic, "horizon": horizon.isoformat(),
                     "detection_seconds": delay, "first_post_onset_anomaly_seconds": delay,
                     "healthy_seconds": (horizon-run.created_at).total_seconds() if not case.root else 0,
                     "healthy_alerts": episodes if not case.root else 0, **result})
    methods = {}
    for method in ("severity", "earliest"):
        grouped = {}
        for key in ("family", "root", "traffic"):
            grouped[key] = {str(value): aggregate([r for r in rows if r[key] == value], method)
                            for value in {r[key] for r in rows}}
        methods[method] = aggregate(rows, method) | {"groups": grouped}
    held_out = [entry for entry in assignments.values() if entry["split"] == "test"]
    report = {"schema_version": 2, "profile": dataset.profile, "seed": dataset.seed,
              "split": split, "counts": dataset.counts(), "included_valid_runs": len(rows),
              "planned_held_out_cases": len(held_out),
              "valid_held_out_runs": sum(len(entry["run_ids"]) for entry in held_out),
              "final_research_results_pending": True,
              "methods": methods, "rows": rows,
              "limitations": "Independent valid real runs only; preliminary engineering results. "
              "Final research evaluation follows complete dataset generation and validation."}
    path = dataset.root / f"{dataset.profile}-{dataset.seed}-{split}-report.json"
    save(path, report)
    lines = ["# Experiment evaluation", "",
             f"Profile: {dataset.profile}-{dataset.seed}; split: {split}; valid included runs: {len(rows)}", "",
             "| Method | Top-1 | Top-3 | MRR | Diagnoses at horizon | Post-onset alerts | "
             "Missed diagnoses | Missed anomalies | Healthy alerts |",
             "| --- | --- | --- | --- | --- | --- | --- | --- | --- |"]
    for name, data in methods.items():
        lines.append(f"| {name} | {data['top1_correct']}/{data['faulty_count']} | "
                     f"{data['top3_correct']}/{data['faulty_count']} | {data['mrr']} | "
                     f"{data['diagnoses_available']}/{data['faulty_count']} | "
                     f"{data['anomaly_detected']}/{data['faulty_count']} | "
                     f"{data['diagnostic_misses']} | {data['anomaly_misses']} | "
                     f"{data['healthy_alert_episodes']} |")
    lines += ["", "Anomaly times include only actual post-onset alerts. Legacy detection "
              "coverage and missed incident fields refer to diagnosis availability at the evaluation horizon. "
              "Legacy mean first detection time includes only diagnosed cases with observed alerts.",
              "", "Final research results are pending complete dataset generation and validation."]
    path.with_suffix(".md").write_text("\n".join(lines)+"\n", encoding="utf-8")
    return report


"""Paired, run-level offline evaluation. All labels remain in this module."""
import random
import tracemalloc
from collections import defaultdict
from statistics import mean
from time import perf_counter

from ..config import NexusError
from ..experiments.checkpoint import save, load
from ..models import Metric, Service
from ..replay import Snapshot
from ..intelligence.features import build_features
from ..intelligence.methods import baseline_diagnosis, baseline_history, telemetry_sizes, timeline_times
from ..intelligence.model_artifact import ModelUnavailable, envelope, load_model
from ..intelligence.ranking import ABLATIONS, rank
from ..intelligence.window import AnalysisConfig, sample_traces, visible
from .dataset import content_digest, fingerprint
from .training import verify_table

BASE_METHODS = ("severity", "earliest", "graph")
LEARNED_METHODS = ("logistic", "forest", "hybrid")
RETENTION = (100, 25, 5)


def measure(call):
    tracemalloc.start()
    started = perf_counter()
    try:
        result = call()
        elapsed = (perf_counter()-started)*1000
        peak = tracemalloc.get_traced_memory()[1]
        return result, elapsed, peak
    finally:
        tracemalloc.stop()


def percentile(values, p):
    if not values:
        return None
    ordered = sorted(values)
    index = (len(ordered)-1)*p
    lower = int(index)
    upper = min(lower+1, len(ordered)-1)
    return ordered[lower]+(ordered[upper]-ordered[lower])*(index-lower)


def candidate_universe(snapshot):
    # Non-trace metadata survives all sampling conditions. A trace-only run
    # falls back to identities genuinely observed in its retained subset.
    known = {o.service for o in snapshot.observations if isinstance(o, (Metric, Service))}
    return tuple(sorted(known or {o.service for o in snapshot.observations}))


def row_for(incident, diagnosis, alerts, latency, peak, monitored_seconds):
    ranked = [s.service for s in diagnosis.suspects]
    ranking = ranked if diagnosis.answered else []
    after = [at for at in alerts if at >= incident.onset]
    seconds = (after[0]-incident.onset).total_seconds() if after and incident.root else None
    episodes = sum(index == 0 or (at-alerts[index-1]).total_seconds() > 5
                   for index, at in enumerate(alerts))
    evidence = {}
    for suspect in diagnosis.suspects:
        if suspect.service in {incident.root, ranked[0] if ranked else None}:
            evidence[suspect.service] = {
                "score": suspect.score, "contributions": suspect.contributions,
                "contrary_evidence": suspect.contrary_evidence,
                "supporting_observation_ids": [str(i) for i in suspect.supporting_observation_ids],
                "propagation_paths": suspect.propagation_paths,
            }
    return {"run_id": str(incident.run_id), "group": incident.group, "profile": incident.profile,
            "split": incident.split, "family": incident.family, "root": incident.root,
            "traffic": incident.traffic, "horizon": incident.horizon.isoformat(),
            "ranking": ranking, "tentative_ranking": ranked, "status": diagnosis.status,
            "candidate_count": len(diagnosis.eligible_services), "incident_detected": diagnosis.incident_detected,
            "first_anomaly_seconds": seconds, "healthy_alerts": episodes if not incident.root else 0,
            "healthy_seconds": monitored_seconds if not incident.root else 0,
            "latency_ms": latency, "peak_python_bytes": peak, "score_gap": diagnosis.score_gap,
            "top_score": diagnosis.suspects[0].score if diagnosis.suspects else None,
            "top_evidence": diagnosis.suspects[0].evidence_completeness if diagnosis.suspects else 0,
            "explanation": diagnosis.summary, "evidence": evidence}


def evaluate_case(incident, snapshot, config, methods, model=None, *, ablations=False,
                  preferred=None, selected_margin=None):
    snapshot = visible(snapshot, config)
    eligible = candidate_universe(snapshot)
    rows = {}
    times = list(timeline_times(snapshot, config))
    monitored = max(0., (snapshot.at-times[0]).total_seconds())
    if "severity" in methods or "earliest" in methods:
        hist, ms, peak = measure(lambda: baseline_history(snapshot, config))
        alerts = [at for at, result in hist[1] if result.suspects]
        if "earliest" in methods:
            diagnosis = baseline_diagnosis(snapshot, config, "earliest", eligible, hist)
            rows["earliest"] = row_for(incident, diagnosis, alerts, ms, peak, monitored)
        if "severity" in methods:
            diagnosis, elapsed, memory = measure(
                lambda: baseline_diagnosis(snapshot, config, "severity", eligible))
            rows["severity"] = row_for(incident, diagnosis, alerts, elapsed, memory, monitored)
    graph_methods = [m for m in methods if m not in ("severity", "earliest")]
    history = defaultdict(list)
    for at in times:
        past = visible(snapshot, config, at)
        final = at == snapshot.at
        for metrics_only in (False, True):
            variants = [m for m in graph_methods if (ablations and m == "metrics_only") == metrics_only]
            if not variants:
                continue
            source = (Snapshot(past.run, past.at, tuple(o for o in past.observations if isinstance(o, Metric)))
                      if metrics_only else past)
            if final:
                features, extraction_ms, extraction_peak = measure(lambda: build_features(source, config))
            else:
                features = build_features(source, config)
            for method in variants:
                algorithm = "graph" if ablations else method
                ablation = method if ablations else "full"
                policy = (config.model_copy(update={"ambiguity_margin": selected_margin})
                          if selected_margin is not None and method == preferred else config)

                def score():
                    learned = ({row.service: model.score(row.values, algorithm) for row in features.candidates}
                               if algorithm != "graph" else None)
                    return rank(features, policy, method=algorithm, ablation=ablation,
                                learned=learned, eligible_services=eligible)

                if final:
                    diagnosis, score_ms, score_peak = measure(score)
                else:
                    diagnosis = score()
                if diagnosis.incident_detected:
                    history[method].append(at)
                if final:
                    # Shared extraction is charged to each method. Summed stage
                    # peaks are a conservative Python-allocation estimate.
                    rows[method] = row_for(incident, diagnosis, history[method],
                                           extraction_ms+score_ms, extraction_peak+score_peak, monitored)
    return rows


def aggregate(rows):
    faulty = [r for r in rows if r["root"]]
    healthy = [r for r in rows if not r["root"]]
    ranks = [r["ranking"].index(r["root"])+1 if r["root"] in r["ranking"] else 0 for r in faulty]
    n = len(faulty)
    answered = sum(bool(r["ranking"]) for r in faulty)
    detected = [r["first_anomaly_seconds"] for r in faulty if r["first_anomaly_seconds"] is not None]
    hours = sum(r["healthy_seconds"] for r in healthy)/3600
    result = {"independent_runs": len(rows), "faulty_runs": n, "healthy_runs": len(healthy),
              "mrr": sum(1/r if r else 0 for r in ranks)/n if n else None,
              "answered": answered, "diagnostic_coverage": answered/n if n else None,
              "abstentions": n-answered, "abstention_rate": (n-answered)/n if n else None,
              "detected": len(detected), "anomaly_detection_coverage": len(detected)/n if n else None,
              "missed_incidents": n-len(detected), "missed_diagnoses": n-answered,
              "mean_first_anomaly_seconds": mean(detected) if detected else None,
              "healthy_alert_episodes": sum(r["healthy_alerts"] for r in healthy),
              "healthy_hours": hours,
              "false_alerts_per_healthy_hour":
                  sum(r["healthy_alerts"] for r in healthy)/hours if hours else None,
              "conditional_top1": sum(r == 1 for r in ranks)/answered if answered else None,
              "candidate_count_range": [min(r["candidate_count"] for r in rows),
                                        max(r["candidate_count"] for r in rows)] if rows else None,
              "latency_p50_ms": percentile([r["latency_ms"] for r in rows], .5),
              "latency_p95_ms": percentile([r["latency_ms"] for r in rows], .95),
              "peak_python_bytes": max((r["peak_python_bytes"] for r in rows), default=None)}
    for k in (1, 2, 3):
        correct = sum(0 < rank <= k for rank in ranks)
        result[f"top{k}_correct"] = correct
        result[f"top{k}"] = correct/n if n else None
    return result


def summarize(rows):
    groups = {}
    for field in ("family", "root", "traffic"):
        groups[field] = {str(value): aggregate([r for r in rows if r[field] == value])
                         for value in sorted({r[field] for r in rows}, key=str)}
    return aggregate(rows) | {"groups": groups}


def paired_delta(reference, candidate, seed=42):
    original = {r["run_id"]: r for r in reference if r["root"]}
    other = {r["run_id"]: r for r in candidate if r["root"]}
    if original.keys() != other.keys():
        raise ValueError("Comparison requires identical independent faulty runs")
    diffs = [int(bool(other[key]["ranking"] and other[key]["ranking"][0] == other[key]["root"]))
             -int(bool(row["ranking"] and row["ranking"][0] == row["root"]))
             for key, row in original.items()]
    result = {"paired_faulty_runs": len(diffs), "top1_delta_percentage_points":
              100*mean(diffs) if diffs else None, "bootstrap_95_percentage_points": None}
    if len(diffs) >= 10:
        rng = random.Random(seed)
        estimates = [100*mean(rng.choices(diffs, k=len(diffs))) for _ in range(1000)]
        result["bootstrap_95_percentage_points"] = [percentile(estimates, .025), percentile(estimates, .975)]
    else:
        result["interval_limitation"] = "Fewer than ten independent faulty pairs; descriptive results only."
    return result


def evaluation_cases(data, split):
    if split == "test":
        return data.incidents("test"), "test"
    validation = data.incidents("validation")
    return (validation, "validation") if validation else (data.incidents(), "development_preliminary")


def compatible_model(data, table, config, cases):
    try:
        artifact = load_model(data.store.root, data.profile, data.seed, config,
                              expected_table=table["table_fingerprint"])
        if {str(c.run_id) for c in cases} & set(artifact.train_run_ids):
            raise ModelUnavailable("Comparison contains training runs; grouped CV is reported separately")
        return artifact, None
    except ModelUnavailable as exc:
        return None, str(exc)


def select_method(rows, partition, config):
    baseline = rows.get("graph", [])
    if partition != "validation" or sum(r["root"] is not None for r in baseline) < 4 or not any(
        r["root"] is None for r in baseline
    ):
        return {"preferred_method": "graph", "ambiguity_margin": config.ambiguity_margin,
                "selected_on_validation": False,
                "rationale": "Insufficient independent validation coverage; graph is the transparent demonstration default."}
    order = ("severity", "earliest", "graph", "logistic", "forest", "hybrid")
    choices = []
    for method, entries in rows.items():
        margins = (config.ambiguity_margin,) if method in ("severity", "earliest") else (.12, .06, .18)
        for margin in margins:
            changed = []
            for row in entries:
                if method in ("severity", "earliest"):
                    changed.append(row)
                    continue
                divisor = 1 if method == "graph" else 4
                answered = (row["incident_detected"] and row["top_evidence"] >= config.minimum_evidence
                            and row["top_score"] is not None and row["top_score"] >= config.minimum_score/divisor
                            and (row["score_gap"] is None or row["score_gap"] >= margin/divisor))
                changed.append(row | {"ranking": row["tentative_ranking"] if answered else []})
            metric = aggregate(changed)
            choices.append((method, margin, metric))
    # Maximize all-case Top-1. Near-equal MRR (within .02) prefers simpler
    # methods, then the margin nearest the predeclared default.
    best_top = max(item[2]["top1"] for item in choices)
    tied = [item for item in choices if item[2]["top1"] == best_top]
    best_mrr = max(item[2]["mrr"] for item in tied)
    selected = min((item for item in tied if item[2]["mrr"] >= best_mrr-.02),
                   key=lambda item: (order.index(item[0]), abs(item[1]-config.ambiguity_margin)))
    return {"preferred_method": selected[0], "ambiguity_margin": selected[1],
            "selected_on_validation": True, "validation_metrics": selected[2],
            "rationale": "All-fault Top-1, MRR within .02, then simpler method and default-nearest margin."}


def comparison(data, table, config=AnalysisConfig(), *, split="development", protocol=None):
    verify_table(table)
    cases, partition = evaluation_cases(data, split)
    model, unavailable = compatible_model(data, table, config, cases)
    methods = list(BASE_METHODS)+list(LEARNED_METHODS if model else ())
    if protocol and protocol.get("model_sha256") and not model:
        raise NexusError("Frozen trained models are unavailable")
    if protocol and model and protocol.get("model_sha256") != envelope(model)["sha256"]:
        raise NexusError("Model artifact differs from frozen protocol")
    if protocol and protocol["preferred_method"] not in methods:
        raise NexusError("Frozen selected method is unavailable")
    by_method = {method: [] for method in methods}
    seen = set(table["content_digests"].values()) if split == "test" else set()
    for incident in cases:
        snapshot = incident.snapshot(data.store, config)
        key = content_digest(snapshot)
        if key in seen:
            raise NexusError("Duplicate recording content across independent evaluation runs")
        seen.add(key)
        rows = evaluate_case(incident, snapshot, config, methods, model,
                             preferred=protocol["preferred_method"] if protocol else None,
                             selected_margin=protocol["ambiguity_margin"] if protocol else None)
        for method, row in rows.items():
            by_method[method].append(row)
    selection = protocol if protocol else select_method(by_method, partition, config)
    result = {"schema_version": 1, "profile": data.profile, "seed": data.seed,
              "partition": partition, "split_fingerprint": data.split_fingerprint,
              "input_fingerprint": data.input_fingerprint(config, split),
              "table_fingerprint": table["table_fingerprint"],
              "independent_runs": len(cases), "methods": {m: summarize(r) for m, r in by_method.items()},
              "rows": by_method, "model_unavailable": unavailable,
              "paired_vs_severity": {m: paired_delta(by_method["severity"], r)
                                     for m, r in by_method.items() if m != "severity"},
              "selection": selection, "final_research_results_pending": split != "test",
              "measurement": "CPU wall-time after snapshot retrieval; tracemalloc Python allocations "
              "(shared extraction peak plus separate score peak for graph methods)."}
    return result


def sampling(data, config=AnalysisConfig(), *, split="development", seeds=(42,), protocol=None):
    cases, partition = evaluation_cases(data, split)
    conditions = []
    for seed in seeds:
        reference = None
        for percent in RETENTION:
            rows, totals = [], defaultdict(int)
            for incident in cases:
                original = visible(incident.snapshot(data.store, config), config)
                sampled = sample_traces(original, percent, seed)
                sizes = telemetry_sizes(sampled)
                full_sizes = telemetry_sizes(original)
                for key, value in sizes.items():
                    totals[key] += value
                    totals[f"original_{key}"] += full_sizes[key]
                rows.append(evaluate_case(incident, sampled, config, ["graph"],
                                           preferred="graph" if protocol and protocol["preferred_method"]=="graph" else None,
                                           selected_margin=protocol["ambiguity_margin"] if protocol else None)["graph"])
            metrics = summarize(rows)
            if reference is None:
                reference = rows
            top = {r["run_id"]: (r["status"], r["ranking"][:1]) for r in reference}
            delta = paired_delta(reference, rows, seed)
            difference = delta["top1_delta_percentage_points"]
            conditions.append({"percent": percent, "seed": seed, "telemetry": dict(totals),
                "trace_storage_reduction": 1-totals["serialized_trace_bytes"]/totals["original_serialized_trace_bytes"]
                    if totals["original_serialized_trace_bytes"] else None,
                "bundle_storage_reduction": 1-totals["compressed_bundle_bytes"]/totals["original_compressed_bundle_bytes"]
                    if totals["original_compressed_bundle_bytes"] else None,
                "changed_diagnoses": sum(top[r["run_id"]] != (r["status"], r["ranking"][:1]) for r in rows),
                "absolute_top1_difference_percentage_points": abs(difference) if difference is not None else None,
                "paired_vs_full": delta, "metrics": metrics, "rows": rows})
    return {"schema_version": 1, "profile": data.profile, "seed": data.seed, "partition": partition,
            "independent_runs": len(cases), "conditions": conditions,
            "input_fingerprint": data.input_fingerprint(config, split),
            "final_research_results_pending": split != "test",
            "semantics": "Whole-trace SHA-256 retention, metrics/events unchanged, each graph rebuilt; "
                         "compressed replay-bundle size and serialized trace bytes, not collection-side savings."}


def ablations(data, config=AnalysisConfig(), *, split="development", protocol=None):
    cases, partition = evaluation_cases(data, split)
    by_variant = {name: [] for name in ABLATIONS}
    for incident in cases:
        rows = evaluate_case(incident, incident.snapshot(data.store, config), config, list(ABLATIONS),
                             ablations=True, preferred="full" if protocol and protocol["preferred_method"]=="graph" else None,
                             selected_margin=protocol["ambiguity_margin"] if protocol else None)
        for name, row in rows.items():
            by_variant[name].append(row)
    return {"schema_version": 1, "profile": data.profile, "seed": data.seed, "partition": partition,
            "independent_runs": len(cases), "input_fingerprint": data.input_fingerprint(config, split),
            "final_research_results_pending": split != "test", "methods": {
                name: summarize(rows) for name, rows in by_variant.items()}, "rows": by_variant,
            "paired_vs_full": {name: paired_delta(by_variant["full"], rows)
                               for name, rows in by_variant.items() if name != "full"}}


def freeze(data, table, result, config, seeds=(42,)):
    training_path = data.directory/"training.json"
    training = load(training_path) if training_path.exists() else {}
    artifact_hash = training.get("model_sha256") if result["model_unavailable"] is None else None
    selection = {key: result["selection"][key] for key in
                 ("preferred_method", "ambiguity_margin", "selected_on_validation", "rationale")}
    protocol = {**selection, "schema_version": 1, "profile": data.profile, "seed": data.seed,
               "split_fingerprint": data.split_fingerprint, "input_fingerprint": data.input_fingerprint(config),
               "table_fingerprint": table["table_fingerprint"], "config_fingerprint": fingerprint(
                   config.model_dump(mode="json")), "config": config.model_dump(mode="json"),
               "model_sha256": artifact_hash, "retention": list(RETENTION), "ablations": list(ABLATIONS),
               "sampling_seeds": list(seeds),
               "horizon_seconds_after_onset": 25, "evaluation_partition": result["partition"]}
    protocol["protocol_fingerprint"] = fingerprint(protocol)
    path = data.directory/"protocol.json"
    if (data.directory/"final.json").exists() and (not path.exists() or load(path) != protocol):
        raise NexusError("A completed held-out evaluation has frozen this protocol")
    save(path, protocol)
    return protocol


def final_protocol(data, table, config, *, validate=True):
    if validate:
        data.require_final_dataset()
    path = data.directory/"protocol.json"
    if not path.exists():
        raise NexusError("Freeze the development comparison before held-out evaluation")
    protocol = load(path)
    if (protocol.get("protocol_fingerprint") != fingerprint(
        {k: v for k, v in protocol.items() if k != "protocol_fingerprint"})
            or protocol["split_fingerprint"] != data.split_fingerprint
            or protocol["table_fingerprint"] != table["table_fingerprint"]
            or protocol["input_fingerprint"] != data.input_fingerprint(config)
            or protocol["config_fingerprint"] != fingerprint(config.model_dump(mode="json"))
            or not protocol["selected_on_validation"]):
        raise NexusError("Frozen protocol is absent, stale or lacks independent validation")
    if validate:
        seen = set(table["content_digests"].values())
        for incident in data.incidents("test"):
            key = content_digest(incident.snapshot(data.store, config))
            if key in seen:
                raise NexusError("Duplicate recording content crosses development and held-out cases")
            seen.add(key)
    return protocol


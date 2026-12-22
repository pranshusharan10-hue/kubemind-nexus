"""Small aggregate reports and charts; artifacts remain in the ignored data directory."""
import csv
import os

from ..experiments.checkpoint import load, save


def generate_report(directory, *, final=False):
    directory.mkdir(parents=True, exist_ok=True)
    names = {"comparison": "final.json" if final else "comparison.json",
             "sampling": "final-sampling.json" if final else "sampling.json",
             "ablation": "final-ablation.json" if final else "ablation.json"}
    results = {key: load(directory/name) for key, name in names.items() if (directory/name).exists()}
    if not results:
        raise ValueError("Run at least one offline comparison before generating reports")
    if final and "comparison" not in results:
        raise ValueError("Run the explicit held-out evaluation before generating its report")
    prefix = "final-" if final else ""
    lines = ["# KubeMind Nexus investigation evaluation", "",
             ("Held-out evaluation of the frozen protocol." if final
              else "Preliminary engineering measurements. Final research results remain pending."),
             "", "## Model eligibility", ""]
    training = load(directory/"training.json") if (directory/"training.json").exists() else {}
    lines.append(f"Training status: {training.get('status', 'pending')}.")
    lines.extend(f"- {reason}" for reason in training.get("reasons", []))
    csv_rows = []

    def add_metrics(study, method, metrics):
        csv_rows.append({"study": study, "method": method, **{key: metrics.get(key) for key in (
            "independent_runs", "faulty_runs", "healthy_runs", "top1_correct", "top1", "top2",
            "top3", "mrr", "diagnostic_coverage", "anomaly_detection_coverage", "missed_incidents",
            "abstention_rate", "conditional_top1", "false_alerts_per_healthy_hour",
            "mean_first_anomaly_seconds", "latency_p50_ms", "latency_p95_ms", "peak_python_bytes")}})
        return (f"| {method} | {metrics['top1_correct']}/{metrics['faulty_runs']} | "
                f"{metrics['mrr']} | {metrics['diagnostic_coverage']} | "
                f"{metrics['anomaly_detection_coverage']} | {metrics['latency_p95_ms']} |")

    header = ["| Method | Top-1 | MRR | Diagnosis coverage | Anomaly coverage | P95 ms |",
              "| --- | --- | --- | --- | --- | --- |"]
    for name in ("comparison", "ablation"):
        if name not in results:
            continue
        result = results[name]
        lines += ["", f"## {name.title()} ({result['independent_runs']} independent runs)", "", *header]
        lines += [add_metrics(name, method, metrics) for method, metrics in result["methods"].items()]
    if "comparison" in results:
        result = results["comparison"]
        selection = result["selection"]
        lines += ["", "## Preferred method", "",
                  f"{selection['preferred_method']}. {selection['rationale']}",
                  "", "## Failure analysis", "",
                  "| Incident | Method | Expected | First answered | Status |",
                  "| --- | --- | --- | --- | --- |"]
        for method, rows in result["rows"].items():
            for row in rows:
                first = row["ranking"][0] if row["ranking"] else "abstained"
                lines.append(f"| {row['family']} | {method} | {row['root'] or 'healthy'} | "
                             f"{first} | {row['status']} |")
        lines += ["", "Exact per-run evidence and component contributions are in the JSON comparison."]
    if "sampling" in results:
        lines += ["", "## Whole-trace retention", "",
                  "| Retention | Seed | Retained traces | Retained trace bytes | Bundle bytes | "
                  "Top-1 | MRR | Changed diagnoses |",
                  "| --- | --- | --- | --- | --- | --- | --- | --- |"]
        for condition in results["sampling"]["conditions"]:
            metrics, sizes = condition["metrics"], condition["telemetry"]
            add_metrics("sampling", f"{condition['percent']}%-{condition['seed']}", metrics)
            lines.append(f"| {condition['percent']}% | {condition['seed']} | {sizes.get('traces', 0)} | "
                         f"{sizes.get('serialized_trace_bytes', 0)} | {sizes.get('compressed_bundle_bytes', 0)} | "
                         f"{metrics['top1_correct']}/{metrics['faulty_runs']} | {metrics['mrr']} | "
                         f"{condition['changed_diagnoses']} |")
    lines += ["", "Times measure local analysis after snapshot retrieval. Memory reports Python allocations, "
              "not host RSS. Trace serialization savings do not measure collection-side resource savings."]
    md = directory/f"{prefix}report.md"
    md.write_text("\n".join(lines)+"\n", encoding="utf-8")
    csv_path = directory/f"{prefix}metrics.csv"
    if csv_rows:
        with csv_path.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(csv_rows[0]))
            writer.writeheader()
            writer.writerows(csv_rows)

    os.environ.setdefault("MPLCONFIGDIR", str((directory/"mpl-cache").resolve()))
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    charts = []

    def finish(fig, name):
        path = directory/f"{prefix}{name}.png"
        fig.tight_layout()
        fig.savefig(path, dpi=140)
        plt.close(fig)
        charts.append(path.name)

    def bars(result, title, name):
        methods = list(result["methods"])
        if not methods or not any(result["methods"][method]["faulty_runs"] for method in methods):
            return
        fig, axes = plt.subplots(1, 2, figsize=(10, 4))
        for axis, key, label in zip(axes, ("top1", "mrr"), ("Top-1 accuracy", "MRR")):
            axis.bar(methods, [result["methods"][m][key] or 0 for m in methods], color="#306a91")
            axis.set_ylim(0, 1)
            axis.set_title(label)
            axis.tick_params(axis="x", rotation=30)
        fig.suptitle(f"{title} - {result['independent_runs']} independent runs")
        finish(fig, name)

    if "comparison" in results:
        result = results["comparison"]
        bars(result, "Method comparison", "method-comparison")
        methods = list(result["methods"])
        families = sorted({family for m in methods for family, v in
                           result["methods"][m]["groups"]["family"].items() if v["faulty_runs"]})
        if families:
            fig, axis = plt.subplots(figsize=(10, 4))
            width = .8/max(1, len(methods))
            for index, method in enumerate(methods):
                axis.bar([i+(index-(len(methods)-1)/2)*width for i in range(len(families))],
                         [result["methods"][method]["groups"]["family"].get(f, {}).get("top1") or 0
                          for f in families], width, label=method)
            axis.set_xticks(range(len(families)), families)
            axis.set_ylim(0, 1)
            axis.set_ylabel("Top-1 accuracy")
            axis.legend()
            finish(fig, "fault-family")
        rows = result["rows"].get("graph", [])
        example = next((r for r in rows if r["family"] == "errors" and r["root"] == "payment"),
                       next((r for r in rows if r["ranking"]), None))
        if example and example["evidence"]:
            top = example["tentative_ranking"][0]
            contributions = example["evidence"][top]["contributions"]
            fig, axis = plt.subplots(figsize=(8, 5))
            signed = sorted(contributions.items(), key=lambda p: p[1])
            axis.barh([k for k, _ in signed], [v for _, v in signed],
                      color=["#b44a47" if v < 0 else "#306a91" for _, v in signed])
            axis.set_xlabel("Score contribution")
            axis.set_title(f"{top} - recorded {example['family']} incident")
            finish(fig, "component-contributions")
    if "ablation" in results:
        bars(results["ablation"], "Graph ablation", "ablation")
    if "sampling" in results:
        fig, axes = plt.subplots(1, 2, figsize=(10, 4))
        conditions = results["sampling"]["conditions"]
        for seed in sorted({c["seed"] for c in conditions}):
            series = sorted((c for c in conditions if c["seed"] == seed), key=lambda c: c["percent"])
            x = [c["percent"] for c in series]
            axes[0].plot(x, [c["metrics"]["top1"] for c in series], marker="o", label=f"seed {seed}")
            axes[1].plot(x, [1-(c["trace_storage_reduction"] or 0) for c in series],
                         marker="o", label=f"Trace bytes, {seed}")
            axes[1].plot(x, [1-(c["bundle_storage_reduction"] or 0) for c in series],
                         marker="s", label=f"Bundle bytes, {seed}")
        axes[0].set_ylabel("Top-1 accuracy")
        axes[1].set_ylabel("Fraction retained")
        for axis in axes:
            axis.set_xlabel("Trace retention (%)")
            axis.set_ylim(0, 1.05)
            axis.legend()
        finish(fig, "trace-retention")
    summary = {"schema_version": 1, "final_research_results_pending": not final or len(results) != 3,
               "markdown": md.name, "csv": csv_path.name, "charts": charts,
               "studies": list(results)}
    save(directory/f"{prefix}report.json", summary)
    return summary


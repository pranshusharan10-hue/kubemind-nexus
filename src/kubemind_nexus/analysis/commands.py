"""Standalone offline analysis commands and researcher-visible artifacts."""
from datetime import datetime
from uuid import UUID

from ..intelligence.model_artifact import MODEL_PROFILES
from ..intelligence.ranking import METHODS
from ..intelligence.window import AnalysisConfig


def add_commands(commands):
    root = commands.add_parser("analysis", help="Graph investigation and offline research pipeline")
    sub = root.add_subparsers(dest="analysis_command", required=True)
    for name in ("graph", "features", "investigate", "compare", "retention"):
        cmd = sub.add_parser(name)
        cmd.add_argument("run_id", type=UUID)
        cmd.add_argument("--at", required=True, type=datetime.fromisoformat)
        cmd.add_argument("--window", type=int, default=120)
        cmd.add_argument("--recent", type=int, default=20)
        cmd.add_argument("--graph-window", type=int)
        cmd.add_argument("--sustained-samples", type=int, default=3)
        if name in ("investigate", "compare", "retention"):
            cmd.add_argument("--model-profile", choices=MODEL_PROFILES, default="full")
            cmd.add_argument("--model-seed", type=int, default=42)
        if name in ("investigate", "retention"):
            cmd.add_argument("--method", choices=(*METHODS, "auto"), default="graph")
            cmd.add_argument("--sampling-seed", type=int, default=42)
        if name == "investigate":
            cmd.add_argument("--retention", type=int, choices=(100, 25, 5), default=100)
    for name in ("audit", "prepare", "train", "benchmark", "sampling", "ablation",
                 "report", "final", "pipeline"):
        cmd = sub.add_parser(name)
        cmd.add_argument("--profile", choices=MODEL_PROFILES, default="available")
        cmd.add_argument("--seed", type=int, default=42)
        if name in ("benchmark", "sampling", "pipeline"):
            cmd.add_argument("--sampling-seed", type=int, action="append")
        if name in ("sampling", "ablation", "report"):
            cmd.add_argument("--split", choices=("development", "test"), default="development")
        if name == "pipeline":
            cmd.add_argument("--final", action="store_true",
                             help="Explicitly evaluate the completed validated held-out full dataset")


def configuration(args):
    window = getattr(args, "window", 120)
    return AnalysisConfig(lookback_seconds=window, recent_seconds=getattr(args, "recent", 20),
                          graph_seconds=getattr(args, "graph_window", None) or min(45, window),
                          sustained_samples=getattr(args, "sustained_samples", 3))


def dispatch(args, store):
    name = args.analysis_command
    config = configuration(args)
    if name in ("graph", "features", "investigate", "compare", "retention"):
        from ..replay import Replay
        from ..intelligence.features import build_features
        from ..intelligence.graph import reconstruct
        from ..intelligence.methods import compare, diagnose, retention_comparison
        from ..intelligence.window import sample_traces
        snapshot = Replay(store, args.run_id, args.at).snapshot(config.lookback_seconds)
        if name == "graph":
            return reconstruct(snapshot, config).graph
        if name == "features":
            return build_features(snapshot, config)
        if name == "compare":
            return compare(snapshot, store.root, config, args.model_profile, args.model_seed)
        if name == "retention":
            return retention_comparison(snapshot, store.root, config, args.sampling_seed,
                                        args.method, args.model_profile, args.model_seed)
        return diagnose(sample_traces(snapshot, args.retention, args.sampling_seed), store.root,
                        args.method, config, args.model_profile, args.model_seed)

    from .dataset import ResearchData
    from .pipeline import (
        audit, pipeline, read_table, run_ablation, run_comparison, run_final, run_sampling,
    )
    from .prepare import prepare
    from .reports import generate_report
    from .training import train
    data = ResearchData(store, args.profile, args.seed)
    seeds = tuple(getattr(args, "sampling_seed", None) or ())
    if name == "audit":
        return audit(data)
    if name == "prepare":
        table = prepare(data, config)
        return {"directory": str(data.directory), "candidate_rows": len(table["rows"]),
                "independent_runs": len(table["content_digests"]),
                "table_fingerprint": table["table_fingerprint"]}
    if name == "train":
        return train(data, read_table(data, config))
    if name == "benchmark":
        result = run_comparison(data, config, seeds or (42,))
        return {"directory": str(data.directory), "partition": result["partition"],
                "methods": {name: {k: v for k,v in method.items() if k != "groups"}
                            for name, method in result["methods"].items()},
                "selection": result["selection"], "model_unavailable": result["model_unavailable"]}
    if name == "sampling":
        result = run_sampling(data, config, seeds, final=args.split == "test")
        return {"directory": str(data.directory), "partition": result["partition"],
                "conditions": [{k: v for k,v in condition.items() if k != "rows"}
                               for condition in result["conditions"]]}
    if name == "ablation":
        result = run_ablation(data, config, final=args.split == "test")
        return {"directory": str(data.directory), "partition": result["partition"],
                "methods": result["methods"]}
    if name == "final":
        result = run_final(data, config)
        return {"directory": str(data.directory), "partition": "test",
                "methods": result["methods"], "protocol_fingerprint": result["protocol_fingerprint"]}
    if name == "report":
        return {"directory": str(data.directory), **generate_report(data.directory, final=args.split == "test")}
    if name == "pipeline":
        return pipeline(data, config, seeds or (42,), final=args.final)
    raise ValueError("Unknown analysis command")


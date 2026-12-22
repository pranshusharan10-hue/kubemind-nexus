import argparse
import json
import sys
from datetime import datetime, timedelta
from pathlib import Path
from uuid import UUID

from pydantic import BaseModel
from pydantic import ValidationError

from .anomaly import detect
from .config import NexusError, Settings, configure_logging
from .evaluation import TruthStore
from .ingestion import ingest
from .investigation import investigate
from .replay import Replay
from .simulation import EPOCH, Scenario, SimulationConfig, generate
from .storage import Store


def output(value: object) -> None:
    def serialize(item):
        if isinstance(item, BaseModel):
            return item.model_dump(mode="json")
        if isinstance(item, (UUID, datetime)):
            return str(item)
        raise TypeError(type(item).__name__)
    print(json.dumps(value, default=serialize, indent=2))


def create_run(store: Store, config: SimulationConfig):
    run, observations, truth = generate(config)
    ingest(store, run, observations)
    TruthStore(store.root / "evaluation").save(truth)
    return run


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(prog="kubemind", description="KubeMind Nexus")
    root.add_argument("--data-dir", type=Path)
    commands = root.add_subparsers(dest="command", required=True)
    for name in ("init", "runs", "demo"):
        commands.add_parser(name)
    commands.add_parser("doctor").add_argument("--lab", action="store_true")
    from .lab.commands import add_commands
    add_commands(commands)
    from .experiments.commands import add_commands as add_experiments
    add_experiments(commands)
    from .analysis.commands import add_commands as add_analysis
    add_analysis(commands)
    simulate = commands.add_parser("simulate")
    simulate.add_argument("--scenario", choices=list(Scenario), default=Scenario.LATENCY)
    simulate.add_argument("--seed", type=int, default=42)
    simulate.add_argument("--duration", type=int, default=600)
    simulate.add_argument("--interval", type=int, default=10)
    simulate.add_argument("--traffic", type=float, default=100)
    simulate.add_argument("--severity", type=float, default=0.8)
    simulate.add_argument("--incident-at", type=int)
    commands.add_parser("info").add_argument("run_id", type=UUID)
    for name in ("replay", "anomalies", "investigate"):
        command = commands.add_parser(name)
        command.add_argument("run_id", type=UUID)
        command.add_argument("--at", type=datetime.fromisoformat, required=True)
        if name == "replay":
            command.add_argument("--window", type=int, default=60)
            command.add_argument("--service")
    export = commands.add_parser("export")
    export.add_argument("run_id", type=UUID)
    export.add_argument("path", type=Path)
    commands.add_parser("import").add_argument("path", type=Path)
    serve = commands.add_parser("serve")
    serve.add_argument("--port", type=int, default=8000)
    return root


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    settings = Settings.from_env()
    configure_logging(settings)
    try:
        store = Store(args.data_dir or settings.data_dir)
        match args.command:
            case "init":
                output({"data_dir": str(store.root), "status": "initialized"})
            case "doctor":
                report = {"python": sys.version.split()[0], "data_dir": str(store.root),
                          "storage": "ready", "runs": len(store.runs())}
                if args.lab:
                    from .lab.infrastructure import Lab
                    report["lab"] = Lab().preflight()
                    output(report)
                    return 0 if report["lab"]["ready"] else 1
                output(report)
            case "lab":
                from .lab.commands import execute
                result, code = execute(args, store)
                output(result)
                return code
            case "experiments":
                from .experiments.commands import dispatch
                result, code = dispatch(args, store)
                output(result)
                return code
            case "analysis":
                from .analysis.commands import dispatch
                output(dispatch(args, store))
            case "simulate":
                config = SimulationConfig(**{key: getattr(args, key) for key in (
                    "scenario", "seed", "duration", "interval", "traffic", "severity", "incident_at"
                )})
                output(create_run(store, config))
            case "runs":
                output(store.runs())
            case "info":
                output(store.run(args.run_id))
            case "replay":
                snapshot = Replay(store, args.run_id, args.at).snapshot(args.window, args.service)
                output({"at": snapshot.at, "observations": snapshot.observations})
            case "anomalies":
                output(detect(Replay(store, args.run_id, args.at).snapshot()))
            case "investigate":
                output(investigate(Replay(store, args.run_id, args.at).snapshot()))
            case "export":
                store.export_bundle(args.run_id, args.path)
                output({"exported": str(args.path)})
            case "import":
                output({"imported_observations": store.import_bundle(args.path)})
            case "demo":
                config = SimulationConfig()
                run = create_run(store, config)
                replay = Replay(store, run.run_id, EPOCH + timedelta(seconds=150))
                before = investigate(replay.snapshot())
                after = investigate(replay.seek(EPOCH + timedelta(seconds=590)).snapshot())
                output({"run": run, "earlier": before, "later": after})
            case "serve":
                import uvicorn
                from .api import create_app
                uvicorn.run(create_app(store.root), host="127.0.0.1", port=args.port)
        return 0
    except (NexusError, ValidationError, ValueError, OSError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())


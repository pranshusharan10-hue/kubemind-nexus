"""CLI extension; offline Phase 1 commands retain their existing interface."""

import time

from . import traffic, workflow
from .infrastructure import Lab


def add_commands(commands) -> None:
    lab = commands.add_parser("lab", help="Local project-owned Kubernetes lab")
    sub = lab.add_subparsers(dest="lab_command", required=True)
    for name in ("up", "status", "down"):
        sub.add_parser(name)
    capture = sub.add_parser("capture")
    capture.add_argument("--duration", type=int, default=90)
    capture.add_argument("--interval", type=int, default=5)
    for name in ("traffic", "demo"):
        command = sub.add_parser(name)
        command.add_argument("--duration", type=int, default=90 if name == "demo" else 30)
        command.add_argument("--rate", type=float, default=5)
        command.add_argument("--concurrency", type=int, default=8)
        command.add_argument("--seed", type=int, default=42)
        command.add_argument("--timeout", type=float, default=4)
        command.add_argument("--max-requests", type=int, default=10000)
        command.add_argument("--profile", choices=("normal", "burst"), default="normal")
        if name == "demo":
            command.add_argument("--interval", type=int, default=5)


def execute(args, store) -> tuple[object, int]:
    lab = Lab()
    match args.lab_command:
        case "up":
            from ..experiments.checkpoint import locked
            with locked(lab.state):
                lab.up()
                deadline = time.monotonic() + 45
                while True:
                    report = workflow.status(lab)
                    if report["ready"] or time.monotonic() >= deadline:
                        return report, 0 if report["ready"] else 1
                    time.sleep(3)
        case "status":
            report = workflow.status(lab)
            return report, 0 if report["ready"] else 1
        case "capture":
            run = workflow.capture(lab, store, args.duration, args.interval)
            return run, 0 if run.recording.status == "complete" else 1
        case "traffic" | "demo":
            config = traffic.TrafficConfig(**{key: getattr(args, key) for key in (
                "duration", "rate", "concurrency", "seed", "timeout", "max_requests", "profile",
            )})
            if args.lab_command == "traffic":
                result = workflow.run_traffic(lab, config)
                return result, 0 if result["successful"] and not result["failed"] else 1
            result = workflow.demo(lab, store, args.duration, args.interval, config)
            return result, 0 if result["run"].recording.status == "complete" else 1
        case "down":
            from ..experiments.checkpoint import locked
            with locked(lab.state):
                lab.down()
            return {"cluster": "kubemind-nexus", "status": "deleted"}, 0
    raise ValueError("Unknown lab command")


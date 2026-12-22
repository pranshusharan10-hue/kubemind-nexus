from uuid import UUID

from ..lab.infrastructure import Lab
from ..lab import workflow
from .checkpoint import Dataset, locked
from .control import cleanup
from .plan import describe
from .report import evaluate, validate
from .runner import diagnose_revision, execute


def add_commands(commands):
    root = commands.add_parser("experiments")
    sub = root.add_subparsers(dest="experiment_command", required=True)
    for name in ("doctor", "cleanup"):
        sub.add_parser(name)
    diagnostic = sub.add_parser("diagnose-revision", help="Reproduce one saved revision case separately")
    diagnostic.add_argument("--profile", choices=("smoke", "pilot", "full"), required=True)
    diagnostic.add_argument("--seed", type=int, default=42)
    diagnostic.add_argument("--run-id", type=UUID, required=True)
    for name in ("plan", "run", "resume", "status", "validate", "report"):
        command = sub.add_parser(name)
        command.add_argument("--profile", choices=("smoke", "pilot", "full"),
                             default="smoke" if name in ("plan", "run") else None)
        command.add_argument("--seed", type=int, default=42 if name in ("plan", "run") else None)
        if name in ("plan", "run"):
            for phase in ("baseline", "incident", "recovery"):
                command.add_argument(f"--{phase}-seconds", type=int)
        if name in ("run", "resume"):
            command.add_argument("--retry-failed", action="store_true")
            command.add_argument("--retain-bundles", action="store_true")
        if name == "report":
            command.add_argument("--split", choices=("development", "test"), default="development")


def dispatch(args, store):
    lab = Lab()
    name = args.experiment_command
    if name == "doctor":
        result = lab.preflight()
        if result["ready"]:
            result["lab"] = workflow.status(lab)
        return result, 0 if result.get("lab", {}).get("ready") else 1
    if name == "plan":
        timing = {phase: getattr(args, f"{phase}_seconds") for phase in
                  ("baseline", "incident", "recovery") if getattr(args, f"{phase}_seconds") is not None}
        return describe(args.profile, args.seed, timing), 0
    if name == "cleanup":
        with locked(lab.state):
            return cleanup(lab), 0
    if name == "diagnose-revision":
        with locked(lab.state):
            dataset = Dataset(store.root, args.profile, args.seed, require_existing=True)
            result = diagnose_revision(lab, store, dataset, args.run_id)
        return result, 0 if result["attempt"]["status"] == "valid" and result["lab_ready"] else 1
    if name in ("run", "resume"):
        with locked(lab.state):
            timing = {phase: getattr(args, f"{phase}_seconds", None) for phase in
                      ("baseline", "incident", "recovery")
                      if getattr(args, f"{phase}_seconds", None) is not None}
            dataset = Dataset(store.root, args.profile, args.seed, timing,
                              require_existing=name == "resume")
            result = execute(lab, store, dataset, args.retry_failed, args.retain_bundles)
            report = evaluate(store, dataset)
            return {"counts": result, "methods": report["methods"]}, 0 if not result["remaining"] else 1
    if name == "report":
        with locked(lab.state):
            dataset = Dataset(store.root, args.profile, args.seed, require_existing=True)
            return evaluate(store, dataset, args.split), 0
    dataset = Dataset(store.root, args.profile, args.seed, require_existing=True)
    if name == "status":
        return dataset.counts(), 0
    if name == "validate":
        result = validate(store, dataset)
        return result, 0 if all(c.get("matches_checkpoint") for c in result["checks"]) else 1
    raise ValueError(f"Unknown experiment command: {name}")


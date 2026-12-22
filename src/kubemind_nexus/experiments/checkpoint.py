"""Atomic evaluator-only checkpoints and process-lifetime lock."""
import json
import os
import sqlite3
from datetime import UTC, datetime
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

from ..lab.infrastructure import LabError
from .plan import matrix


def save(path: Path, data: dict):
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    with temp.open("w", encoding="utf-8") as stream:
        json.dump(data, stream, indent=2)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temp, path)


def load(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


@contextmanager
def locked(state: Path):
    state.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(state / "experiment-lock.sqlite", timeout=0)
    try:
        try:
            db.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError as exc:
            raise LabError("Another experiment controller is active") from exc
        yield
    finally:
        db.close()


class Dataset:
    def __init__(self, root: Path, profile: str | None = None, seed: int = 42,
                 timing: dict | None = None):
        self.root = root / "experiments" / "v1"
        self.latest = self.root / "latest.json"
        if profile is None:
            pointer = load(self.latest)
            profile, seed = pointer["profile"], pointer["seed"]
        self.profile, self.seed = profile, seed
        self.path = self.root / f"{profile}-{seed}.json"
        existing = load(self.path) if self.path.exists() else None
        saved_timing = existing.get("timing", {}) if existing else {}
        if existing and timing and timing != saved_timing:
            raise LabError("Timing differs from checkpoint; choose a different seed")
        timing = saved_timing if existing else (timing or {})
        self.cases = matrix(profile, seed, timing)
        self.state = existing if existing else {
            "schema_version": 1, "profile": profile, "seed": seed,
            "timing": timing,
            "cases": {case.key: {"config": case.model_dump(mode="json"), "attempts": []}
                      for case in self.cases},
        }
        if list(self.state["cases"]) != [case.key for case in self.cases]:
            raise LabError("Saved matrix differs from current configuration")
        if any(self.state["cases"][case.key]["config"] != case.model_dump(mode="json")
               for case in self.cases):
            raise LabError("Checkpoint configuration hash mismatch")

    def persist(self):
        save(self.path, self.state)
        save(self.latest, {"profile": self.profile, "seed": self.seed})

    def counts(self):
        statuses = [entry["attempts"][-1]["status"] if entry["attempts"] else "pending"
                    for entry in self.state["cases"].values()]
        valid = sum(s == "valid" for s in statuses)
        pending = sum(s == "pending" for s in statuses)
        remaining = len(statuses)-valid
        durations = [(datetime.fromisoformat(a["completed_at"])-datetime.fromisoformat(a["started_at"])).total_seconds()
                     for e in self.state["cases"].values() for a in e["attempts"]
                     if a.get("completed_at")]
        estimate = remaining * (sum(durations)/len(durations) if durations else 200)
        return {"total": len(statuses), "attempted": len(statuses)-pending,
                "attempts": sum(len(e["attempts"]) for e in self.state["cases"].values()),
                "completed": sum(s not in ("pending", "running", "interrupted") for s in statuses),
                "valid": valid, "invalid": sum(s not in ("valid", "pending", "running", "interrupted")
                                              for s in statuses), "pending": pending,
                "remaining": remaining, "estimated_remaining_seconds": round(estimate)}

    def log(self, event, case, attempt):
        path = self.root / f"{self.profile}-{self.seed}-progress.jsonl"
        with path.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps({"event": event, "case": case.key, "run_id": attempt["run_id"],
                                     "status": attempt["status"], "time": datetime.now(UTC).isoformat()})+"\n")
            stream.flush()
            os.fsync(stream.fileno())

    def split(self):
        # Stable hash allocation stratified by family, entire independent case kept together.
        groups = {}
        for case in self.cases:
            groups.setdefault(case.family, []).append(case)
        assignments = {}
        labels = {"development": {}, "test": {}}
        for family, cases in groups.items():
            ordered = sorted(cases, key=lambda c: c.key)
            n = len(ordered)
            held = max(1, round(n*.2)) if n >= 3 else 0
            validation = held
            for index, case in enumerate(ordered):
                split = "test" if index < held else "validation" if index < held+validation else "train"
                attempts = [a for a in self.state["cases"][case.key]["attempts"]
                            if a["status"] == "valid"]
                assignments[case.key] = {"split": split, "run_ids": [a["run_id"] for a in attempts]}
                for attempt in attempts:
                    partition = "test" if split == "test" else "development"
                    labels[partition][attempt["run_id"]] = {
                        "family": family, "root": case.root, "config_hash": case.key,
                        "intervention_start": attempt.get("intervention_start"),
                        "intervention_end": attempt.get("intervention_end"),
                    }
        save(self.root / f"{self.profile}-{self.seed}-splits.json",
             {"schema_version": 1, "assignments": assignments})
        for partition, entries in labels.items():
            save(self.root / f"{self.profile}-{self.seed}-{partition}-labels.json",
                 {"schema_version": 1, "labels": entries})
        return assignments


"""Atomic evaluator-only checkpoints and process-lifetime lock."""
import json
import os
import sqlite3
from datetime import UTC, datetime
from contextlib import closing, contextmanager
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
def locked(state: Path, timeout: float = 2.0):
    """An OS-backed lock, not a PID marker. A surviving file does not imply ownership."""
    state.mkdir(parents=True, exist_ok=True)
    try:
        connection = sqlite3.connect(state / "experiment-lock.sqlite", timeout=timeout)
    except sqlite3.Error as exc:
        raise LabError(f"Experiment lock could not be opened: {exc}") from exc
    with closing(connection) as db:
        try:
            db.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError as exc:
            code = (getattr(exc, "sqlite_errorcode", 0) or 0) & 0xff
            if code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                raise LabError("Another controller holds the experiment lock (or temporary SQLite "
                               "lock contention); retry once it exits") from exc
            raise LabError(f"Experiment lock could not be acquired: {exc}") from exc
        try:
            yield
        finally:
            db.rollback()


def valid_attempt(entry):
    """Keep the first valid independent result; later attempts are audit history."""
    return next((attempt for attempt in entry["attempts"] if attempt["status"] == "valid"), None)


def save_if_changed(path: Path, data: dict):
    if not path.exists() or load(path) != data:
        save(path, data)


class Dataset:
    def __init__(self, root: Path, profile: str | None = None, seed: int | None = None,
                 timing: dict | None = None, *, require_existing: bool = False):
        self.root = root / "experiments" / "v1"
        self.latest = self.root / "latest.json"
        if profile is None:
            if seed is not None:
                raise LabError("Specify --profile when selecting --seed")
            if not self.latest.exists():
                raise LabError("No previous experiment checkpoint; select --profile and --seed")
            pointer = load(self.latest)
            profile, seed = pointer["profile"], pointer["seed"]
        if seed is None:
            seed = 42
        self.profile, self.seed = profile, seed
        self.path = self.root / f"{profile}-{seed}.json"
        existing = load(self.path) if self.path.exists() else None
        if require_existing and existing is None:
            raise LabError(f"No saved checkpoint for {profile}-{seed}")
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
        if (self.state.get("schema_version") != 1 or self.state.get("profile") != profile
                or self.state.get("seed") != seed):
            raise LabError("Checkpoint profile, seed or schema does not match requested dataset")
        if list(self.state["cases"]) != [case.key for case in self.cases]:
            raise LabError("Saved matrix differs from current configuration")
        if any(self.state["cases"][case.key]["config"] != case.model_dump(mode="json")
               for case in self.cases):
            raise LabError("Checkpoint configuration hash mismatch")

    def persist(self):
        save(self.path, self.state)
        save(self.latest, {"profile": self.profile, "seed": self.seed})

    def counts(self):
        statuses = ["valid" if valid_attempt(entry) else
                    entry["attempts"][-1]["status"] if entry["attempts"] else "pending"
                    for entry in self.state["cases"].values()]
        valid = sum(s == "valid" for s in statuses)
        pending = sum(s == "pending" for s in statuses)
        remaining = len(statuses)-valid
        durations = [(datetime.fromisoformat(a["completed_at"])-datetime.fromisoformat(a["started_at"])).total_seconds()
                     for e in self.state["cases"].values() for a in e["attempts"]
                     if a.get("completed_at")]
        estimate = remaining * (sum(durations)/len(durations) if durations else 200)
        return {"profile": self.profile, "seed": self.seed,
                "total": len(statuses), "attempted": len(statuses)-pending,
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
                retained = valid_attempt(self.state["cases"][case.key])
                attempts = [retained] if retained else []
                assignments[case.key] = {"split": split, "run_ids": [a["run_id"] for a in attempts]}
                for attempt in attempts:
                    partition = "test" if split == "test" else "development"
                    if any(attempt["run_id"] in entries for entries in labels.values()):
                        raise LabError("A valid telemetry run is assigned to multiple independent cases")
                    labels[partition][attempt["run_id"]] = {
                        "family": family, "root": case.root, "config_hash": case.key,
                        "intervention_start": attempt.get("intervention_start"),
                        "intervention_end": attempt.get("intervention_end"),
                    }
        save_if_changed(self.root / f"{self.profile}-{self.seed}-splits.json",
             {"schema_version": 1, "assignments": assignments})
        for partition, entries in labels.items():
            save_if_changed(self.root / f"{self.profile}-{self.seed}-{partition}-labels.json",
                 {"schema_version": 1, "labels": entries})
        return assignments


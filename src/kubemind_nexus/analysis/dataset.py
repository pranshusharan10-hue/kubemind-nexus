"""Read-only access to independent Phase 3 cases and frozen split assignments."""
import hashlib
import json
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from uuid import UUID

from ..config import NexusError
from ..experiments.checkpoint import Dataset, load, valid_attempt
from ..models import Source
from ..replay import Replay
from ..storage import Store, timestamp
from ..intelligence.window import AnalysisConfig

PROFILES = ("smoke", "pilot", "full", "available")


def fingerprint(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     allow_nan=False).encode()).hexdigest()


def output_dir(root: Path, profile: str, seed: int):
    if profile not in PROFILES or not isinstance(seed, int):
        raise ValueError("Invalid analysis profile or seed")
    return root / "analysis" / "v1" / f"{profile}-{seed}"


@dataclass(frozen=True)
class Incident:
    profile: str
    group: str
    run_id: UUID
    split: str
    family: str
    root: str | None
    traffic: str
    onset: datetime
    horizon: datetime
    case: object
    attempt: dict

    def snapshot(self, store, config):
        return Replay(store, self.run_id, self.horizon).snapshot(config.lookback_seconds)


def split_assignments(dataset):
    path = dataset.root / f"{dataset.profile}-{dataset.seed}-splits.json"
    if path.exists():
        manifest = load(path)
        if manifest.get("schema_version") != 1:
            raise NexusError("Unsupported split manifest")
        assigned = manifest["assignments"]
        if set(assigned) != {case.key for case in dataset.cases}:
            raise NexusError("Split case identities differ from checkpoint")
        result = {}
        for key, entry in assigned.items():
            if entry["split"] not in ("train", "validation", "test"):
                raise NexusError("Unknown dataset split")
            retained = valid_attempt(dataset.state["cases"][key])
            if any(retained is None or run != retained["run_id"] for run in entry["run_ids"]):
                raise NexusError("Split references a different retained run")
            result[key] = entry["split"]
        return result
    # Deterministic fallback uses the same grouping as Phase 3. Persist it in
    # the analysis manifest rather than modifying the research checkpoint.
    by_family = defaultdict(list)
    for case in dataset.cases:
        by_family[case.family].append(case.key)
    result = {}
    for keys in by_family.values():
        n = len(keys)
        held = max(1, round(n*.2)) if n >= 3 else 0
        for index, key in enumerate(sorted(keys)):
            result[key] = "test" if index < held else "validation" if index < held*2 else "train"
    return result


class ResearchData:
    def __init__(self, store: Store, profile="available", seed=42):
        self.store, self.profile, self.seed = store, profile, seed
        self.directory = output_dir(store.root, profile, seed)
        profiles = ("smoke", "pilot", "full") if profile == "available" else (profile,)
        self.datasets = [
            Dataset(store.root, p, seed, require_existing=True) for p in profiles
            if (store.root/"experiments"/"v1"/f"{p}-{seed}.json").exists()
        ]
        if profile != "available" and not self.datasets:
            raise NexusError(f"No checkpoint for {profile}-{seed}")
        self.splits = {d.profile: split_assignments(d) for d in self.datasets}
        self.manifest = []
        groups, ids = {}, {}
        for dataset in self.datasets:
            for case in dataset.cases:
                a = valid_attempt(dataset.state["cases"][case.key])
                split = self.splits[dataset.profile][case.key]
                if a:
                    rid = a["run_id"]
                    identity = (case.key, split)
                    if rid in ids and ids[rid] != identity:
                        raise NexusError("Duplicate run assigned to different case/split")
                    if case.key in groups and groups[case.key] != (rid, split):
                        raise NexusError("Related case crosses profiles with incompatible retained runs/splits")
                    ids[rid], groups[case.key] = identity, (rid, split)
                self.manifest.append({"profile": dataset.profile, "case": case.key,
                                      "split": split, "run_id": a["run_id"] if a else None})
        self.split_fingerprint = fingerprint(self.manifest)

    def incidents(self, split="development"):
        if split not in ("development", "train", "validation", "test"):
            raise ValueError("Unknown evaluation split")
        if self.profile == "available" and split == "test":
            raise NexusError("Held-out evaluation requires one explicit research profile")
        seen = set()
        result = []
        for dataset in self.datasets:
            for case in dataset.cases:
                partition = self.splits[dataset.profile][case.key]
                if partition == "test" and split != "test":
                    continue
                if split != "development" and partition != split:
                    continue
                a = valid_attempt(dataset.state["cases"][case.key])
                if not a or a["run_id"] in seen:
                    continue
                rid = UUID(a["run_id"])
                run = self.store.run(rid)
                if run.source != Source.LOCAL_KUBERNETES or not run.recording or run.recording.status != "complete":
                    raise NexusError(f"Valid checkpoint references incomplete or non-real run {rid}")
                onset = datetime.fromisoformat(a["intervention_start"])
                end = datetime.fromisoformat(a["intervention_end"])
                horizon = min(onset+timedelta(seconds=25), end)
                if not run.created_at <= onset <= horizon <= run.recording.ended_at:
                    raise NexusError("Invalid evaluation horizon")
                result.append(Incident(dataset.profile, case.key, rid, partition, case.family,
                                       case.root, case.traffic, onset, horizon, case, a))
                seen.add(a["run_id"])
        return result

    def audit(self):
        reports = []
        for dataset in self.datasets:
            partitions = self.splits[dataset.profile]
            statuses = Counter(a["status"] for e in dataset.state["cases"].values() for a in e["attempts"])
            valid = [c for c in dataset.cases if valid_attempt(dataset.state["cases"][c.key])]
            development = [c for c in valid if partitions[c.key] != "test"]
            reports.append({
                **dataset.counts(), "attempt_statuses": dict(statuses),
                "missing_telemetry_attempts": statuses["limited_telemetry"]+statuses["insufficient_observations"],
                "recovery_failures": statuses["recovery_failed"],
                "planned_splits": dict(Counter(partitions.values())),
                "valid_splits": dict(Counter(partitions[c.key] for c in valid)),
                "valid_development_faulty": sum(c.root is not None for c in development),
                "valid_development_healthy": sum(c.root is None for c in development),
                "development_by_family": dict(Counter(c.family for c in development)),
                "development_by_target": dict(Counter(c.root or "healthy" for c in development)),
                "development_by_traffic": dict(Counter(c.traffic for c in development)),
            })
        incidents = self.incidents()
        from ..experiments.quality import assess
        validated = []
        for incident in incidents:
            run = self.store.run(incident.run_id)
            status, reasons, _ = assess(incident.case, run, self.store.query(run.run_id), incident.attempt)
            if status != "valid":
                raise NexusError(f"Previously valid development case failed independent validation: {run.run_id}: {reasons}")
            validated.append({"run_id": str(run.run_id), "status": status})
        return {"schema_version": 1, "profile": self.profile, "seed": self.seed,
                "profiles": reports, "split_fingerprint": self.split_fingerprint,
                "independent_development_runs": len(incidents),
                "development_faulty": sum(i.root is not None for i in incidents),
                "development_healthy": sum(i.root is None for i in incidents),
                "development_validation": validated,
                "final_research_results_pending": True,
                "source": "local_kubernetes", "notes": "Diagnostic and synthetic runs are excluded."}

    def input_fingerprint(self, config: AnalysisConfig, split="development"):
        # Hash the actual indexed, causally available bytes; future appends
        # outside this horizon cannot invalidate a historical feature artifact.
        hashes = []
        with self.store.connect() as db:
            for incident in self.incidents(split):
                start = incident.horizon-timedelta(seconds=config.lookback_seconds)
                rows = db.execute(
                    "SELECT id,sha FROM observations WHERE run=? AND event>=? AND event<=? "
                    "AND observed<=? ORDER BY id",
                    (str(incident.run_id), timestamp(start), timestamp(incident.horizon),
                     timestamp(incident.horizon)),
                )
                h = hashlib.sha256()
                for row in rows:
                    h.update(f"{row['id']}:{row['sha']}\n".encode())
                hashes.append((incident.group, str(incident.run_id), incident.split,
                               incident.horizon.isoformat(), h.hexdigest()))
        return fingerprint({"schema": 1, "splits": self.split_fingerprint,
                            "config": config.model_dump(mode="json"), "runs": hashes})

    def require_final_dataset(self):
        if self.profile != "full" or len(self.datasets) != 1:
            raise NexusError("Final evaluation requires an explicit full-profile checkpoint")
        dataset = self.datasets[0]
        if dataset.counts()["valid"] != dataset.counts()["total"]:
            raise NexusError("Final evaluation pending complete valid research matrix")
        from ..experiments.quality import assess
        for case in dataset.cases:
            attempt = valid_attempt(dataset.state["cases"][case.key])
            run = self.store.run(UUID(attempt["run_id"]))
            status, reasons, _ = assess(case, run, self.store.query(run.run_id), attempt)
            if status != "valid":
                raise NexusError(f"Independent dataset validation failed: {run.run_id}: {reasons}")


def content_digest(snapshot):
    """Ignore import identifiers while retaining all actual observation content."""
    rows = []
    for item in snapshot.observations:
        data = item.model_dump(mode="json", exclude={"run_id", "observation_id"})
        rows.append(json.dumps(data, sort_keys=True, separators=(",", ":")))
    return fingerprint(sorted(rows))


"""Run one independent experiment at a time and preserve every attempted capture."""
import sys
import shutil
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from threading import Event
from uuid import UUID, uuid4

from ..lab import traffic, workflow
from ..lab.infrastructure import Lab, LabError
from ..lab.recorder import record
from . import control
from .quality import assess


def now():
    return datetime.now(UTC).isoformat()


def ready(lab):
    status = lab.status()["workloads"]
    return all(status.get(name, {}).get("ready") == 1 for name in (
        "gateway", "checkout", "inventory", "payment", "prometheus", "collector", "trace-store"))


def perform(lab, store, case, attempt, persist, retain):
    run_id = UUID(attempt["run_id"])
    stop, finish, started = Event(), Event(), Event()
    attempt.update(windows={}, traffic={}, recovered=False, applied=False)
    persist()
    captured = None

    def phase(base, name, duration, index):
        attempt["windows"][name] = [now(), None]
        stats = traffic.generate(base, traffic.TrafficConfig(
            duration=duration, rate=3 if case.family == "variation" and name == "baseline" else 5,
            seed=case.workload_seed+index, profile=case.traffic,
            max_requests=2000, concurrency=8), stop)
        attempt["windows"][name][1] = now()
        attempt["traffic"][name] = stats
        persist()
        if stop.is_set():
            raise KeyboardInterrupt
        return stats

    if not ready(lab):
        raise LabError("Lab not ready")
    with lab.forward("gateway", 8080) as base:
        warmup = traffic.generate(base, traffic.TrafficConfig(
            duration=10, seed=case.workload_seed, rate=5), stop)
        attempt["warmup"] = warmup
        if warmup["failed"] or not warmup["successful"] or stop.is_set():
            raise LabError("Warm-up was unhealthy")
        with workflow.sources(lab) as polls, ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(record, store, polls, 360, 5, stop,
                                     run_id=run_id, started_event=started, finish=finish)
            try:
                if not started.wait(10):
                    raise LabError("Recorder did not start")
                baseline = phase(base, "baseline", case.baseline, 1)
                if baseline["failed"] or not baseline["successful"]:
                    raise LabError("Baseline traffic unhealthy")
                if case.family == "distractor":
                    attempt["distractor"] = control.rollout(lab, "payment", False)
                if case.family in ("revision", "rollout"):
                    attempt["intervention_requested"] = now()
                    attempt["rollout"] = control.rollout(lab, case.target, case.root is not None)
                    attempt["intervention_start"] = now()
                    attempt["applied"] = True
                elif case.root:
                    attempt["intervention_requested"] = now()
                    applied = control.control(lab, case.target, "/activate", {
                        "family": "latency" if case.family == "distractor" else case.family,
                        "duration": case.incident+12, "intensity": case.intensity,
                        "fraction": case.fraction, "seed": case.seed,
                    })
                    attempt["activation"] = applied
                    attempt["intervention_start"] = applied["started"]
                else:
                    attempt["intervention_start"] = now()
                persist()
                phase(base, "incident", case.incident, 2)
                if case.family in ("revision", "rollout"):
                    control.restore(lab, case.target)
                    attempt["intervention_end"] = now()
                elif case.root:
                    cleared = control.control(lab, case.target, "/clear", {})
                    attempt["removal"] = cleared
                    attempt["applied"] = cleared["applied"] > 0
                    attempt["intervention_end"] = cleared["ended"]
                else:
                    attempt["intervention_end"] = now()
                if case.family == "distractor":
                    control.restore(lab, "payment")
                persist()
                recovery = phase(base, "recovery", case.recovery, 3)
                attempt["recovered"] = bool(recovery["successful"] and not recovery["failed"] and ready(lab))
                attempt["recovery_time"] = now()
            except KeyboardInterrupt:
                stop.set()
                attempt["status"] = "interrupted"
            except (LabError, ValueError, OSError) as exc:
                attempt["status"] = "invalid"
                attempt["reasons"] = [str(exc)]
            finally:
                try:
                    attempt["cleanup"] = control.cleanup(lab)
                except (LabError, OSError, ValueError) as exc:
                    attempt["recovered"] = False
                    attempt["status"] = "recovery_failed"
                    attempt["reasons"] = [str(exc)]
                finish.set()
                captured = future.result(timeout=120)
                persist()
    if captured:
        items = store.query(run_id)
        attempt["observations"] = len(items)
        archive = store.root / "experiments" / "v1" / "bundles" / f"{run_id}.jsonl.gz"
        archive.parent.mkdir(parents=True, exist_ok=True)
        store.export_bundle(run_id, archive)
        attempt["artifact_bytes"] = archive.stat().st_size
        if not retain:
            archive.unlink()
        if attempt["status"] == "running":
            attempt["status"], attempt["reasons"], attempt["evidence"] = assess(
                case, captured, items, attempt)
        attempt["completed_at"] = now()
        persist()


def execute(lab: Lab, store, dataset, retry_failed=False, retain=False):
    if not lab.preflight()["ready"]:
        raise LabError("Lab preflight failed; run lab up")
    control.cleanup(lab)
    if not workflow.status(lab)["ready"]:
        raise LabError("Lab readiness check failed after reconciliation")
    dataset.persist()
    for case in dataset.cases:
        entry = dataset.state["cases"][case.key]
        attempts = entry["attempts"]
        if attempts and attempts[-1]["status"] == "valid":
            continue
        if attempts and attempts[-1]["status"] == "running":
            attempts[-1]["status"] = "interrupted"
            dataset.persist()
        elif attempts and attempts[-1]["status"] != "interrupted" and not retry_failed:
            continue
        # The evaluator record is checkpointed before capture starts.
        attempt = {"run_id": str(uuid4()), "status": "running", "started_at": now(),
                   "config_hash": case.key, "expected_relationships": {
                       "checkout": ["gateway->checkout"],
                       "inventory": ["checkout->inventory", "gateway->checkout"],
                       "payment": ["checkout->payment", "gateway->checkout"],
                   }.get(case.root, [])}
        attempts.append(attempt)
        dataset.persist()
        dataset.log("started", case, attempt)
        if shutil.disk_usage(store.root).free < 5*2**30:
            attempt.update(status="interrupted", reasons=["Insufficient disk space"])
            dataset.persist()
            break
        counts = dataset.counts()
        print(f"Experiment {counts['attempted']}/{counts['total']} {case.family} "
              f"{case.target or 'control'}; estimated remaining {counts['estimated_remaining_seconds']//60} min",
              file=sys.stderr, flush=True)
        try:
            perform(lab, store, case, attempt, dataset.persist, retain)
        except KeyboardInterrupt:
            attempt.update(status="interrupted", reasons=["Controller interrupted"])
            control.cleanup(lab)
            dataset.persist()
            break
        except (LabError, OSError, ValueError) as exc:
            attempt.update(status="invalid" if attempt.get("recovered") else "recovery_failed",
                           reasons=[str(exc)])
            dataset.persist()
            dataset.log("failed", case, attempt)
            break
        dataset.log("finished", case, attempt)
        print(f"  {attempt['status']} run={attempt['run_id']} observations={attempt.get('observations', 0)}",
              file=sys.stderr, flush=True)
        if attempt["status"] in ("interrupted", "recovery_failed") or not attempt.get("recovered"):
            break
    dataset.split()
    return dataset.counts()


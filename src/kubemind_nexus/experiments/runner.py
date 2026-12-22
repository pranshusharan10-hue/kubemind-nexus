"""Run one independent experiment at a time and preserve every attempted capture."""
import sys
import shutil
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Event
from uuid import UUID, uuid4

from ..lab import prometheus, traffic, workflow
from ..lab.infrastructure import Lab, LabError
from ..lab.recorder import record
from . import control
from .checkpoint import save, valid_attempt
from .quality import assess


def now():
    return datetime.now(UTC).isoformat()


def ready(lab):
    status = lab.status()["workloads"]
    return all(status.get(name, {}).get("ready") == 1 for name in (
        "gateway", "checkout", "inventory", "payment", "prometheus", "collector", "trace-store"))


def traffic_window(base, case, name, duration, index, stop):
    started = now()
    stats = traffic.generate(base, traffic.TrafficConfig(
        duration=duration, rate=3 if case.family == "variation" and name == "baseline" else 5,
        seed=case.workload_seed+index, profile=case.traffic,
        max_requests=2000, concurrency=8), stop)
    return {"window": [started, now()], "traffic": stats}


def health_issues(stats, baseline=None):
    issues = []
    if not stats["successful"] or stats["failed"]:
        issues.append(f"{stats['failed']}/{stats['total']} requests failed; "
                      f"{stats['successful']} succeeded")
    if baseline is not None:
        latency, before = stats["median_ms"], baseline["median_ms"]
        if latency is None or before is None or latency > before + 100:
            issues.append(f"Gateway median latency {latency} ms exceeds recovery bound "
                          f"(baseline {before} ms + 100 ms)")
    return issues


def stabilize_revision(lab, base, case, attempt, baseline, persist, stop):
    """Run a bounded convergence stage outside the measured recovery window."""
    verification = attempt["recovery_verification"]
    duration = prometheus.RATE_WINDOW_SECONDS + prometheus.SCRAPE_INTERVAL_SECONDS
    gate = {"rate_window_seconds": prometheus.RATE_WINDOW_SECONDS,
            "scrape_interval_seconds": prometheus.SCRAPE_INTERVAL_SECONDS,
            "required_clean_seconds": duration, "checks": [], "passed": False}
    verification.update(stage="stabilization", stabilization=gate)
    persist()
    # Service endpoint changes and upstream keep-alive connections may still
    # be converging after Kubernetes announces a ready rollout.
    gate["transition"] = traffic_window(base, case, "transition",
                                         prometheus.SCRAPE_INTERVAL_SECONDS, 10, stop)
    persist()
    if stop.is_set():
        raise KeyboardInterrupt
    for index in range(2):
        check = traffic_window(base, case, "stabilization", duration, 11+index, stop)
        gate["checks"].append(check)
        persist()
        if stop.is_set():
            raise KeyboardInterrupt
        issues = health_issues(check["traffic"], baseline)
        if check["traffic"]["duration_seconds"] < duration:
            issues.append("Clean traffic did not cover the full Prometheus stabilization interval")
        try:
            check["workloads_ready"] = ready(lab)
            if not check["workloads_ready"]:
                issues.append("Lab deployments not fully ready")
            newer_than = datetime.fromisoformat(check["window"][0]) + timedelta(
                seconds=prometheus.RATE_WINDOW_SECONDS)
            with lab.forward("prometheus", 9090) as prom:
                check["freshness"] = prometheus.recovery_freshness(prom, newer_than)
            if not check["freshness"]["ready"]:
                issues.append("Fresh post-transition Prometheus scrapes unavailable")
        except (LabError, OSError, ValueError, KeyError, TypeError, OverflowError) as exc:
            issues.append(f"Recovery readiness/freshness check failed: {exc}")
        check["issues"] = issues
        if not issues:
            gate.update(passed=True, verified_at=now())
            persist()
            return
        persist()
        if index == 0 and stop.wait(2):
            raise KeyboardInterrupt
    raise LabError("Recovery stabilization failed: " + ", ".join(gate["checks"][-1]["issues"]))


def perform(lab, store, case, attempt, persist, retain):
    run_id = UUID(attempt["run_id"])
    stop, finish, started = Event(), Event(), Event()
    attempt.update(windows={}, traffic={}, recovered=False, applied=False)
    persist()
    captured = None
    revision_case = case.family in ("revision", "rollout", "distractor")

    def phase(base, name, duration, index):
        result = traffic_window(base, case, name, duration, index, stop)
        attempt["windows"][name] = result["window"]
        stats = result["traffic"]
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
        persist()
        if stop.is_set():
            raise KeyboardInterrupt
        if warmup["failed"] or not warmup["successful"]:
            raise LabError("Warm-up was unhealthy")
        with workflow.sources(lab) as polls, ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(record, store, polls, 600 if revision_case else 360, 5, stop,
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
                if revision_case:
                    attempt["recovery_verification"] = {"stage": "rollback", "started_at": now()}
                    persist()
                if case.family in ("revision", "rollout"):
                    attempt["recovery_verification"]["rollback"] = control.restore(lab, case.target)
                    attempt["intervention_end"] = now()
                elif case.root:
                    cleared = control.control(lab, case.target, "/clear", {})
                    attempt["removal"] = cleared
                    attempt["applied"] = cleared["applied"] > 0
                    attempt["intervention_end"] = cleared["ended"]
                else:
                    attempt["intervention_end"] = now()
                if case.family == "distractor":
                    attempt["recovery_verification"]["rollback"] = control.restore(lab, "payment")
                persist()
                if revision_case:
                    verification = attempt["recovery_verification"]
                    restored = verification["rollback"]
                    rollout = attempt["distractor"] if case.family == "distractor" else attempt["rollout"]
                    if (not restored or not restored["template_verified"] or not restored["restored_revision"]
                            or restored["restored_template_sha256"] != rollout["baseline_template_sha256"]
                            or restored["restored_revision"] == rollout["revision"]):
                        raise LabError("Rollback configuration or revision could not be verified")
                    stabilize_revision(lab, base, case, attempt, baseline, persist, stop)
                    verification["stage"] = "measured_recovery"
                    persist()
                recovery = phase(base, "recovery", case.recovery, 3)
                issues = health_issues(recovery, baseline if revision_case else None)
                workloads_ready = ready(lab)
                if not workloads_ready:
                    issues.append("Lab deployments not fully ready after recovery")
                attempt["recovery_check"] = {"traffic": recovery, "issues": issues,
                                             "workloads_ready": workloads_ready}
                attempt["recovered"] = not issues
                attempt["recovery_time"] = now()
                if revision_case:
                    verification["stage"] = "complete" if not issues else "measured_recovery"
                    verification["issues"] = issues
                persist()
            except KeyboardInterrupt:
                stop.set()
                attempt["status"] = "interrupted"
                persist()
            except (LabError, ValueError, OSError) as exc:
                attempt["status"] = ("recovery_failed" if "recovery_verification" in attempt
                                     else "invalid")
                attempt["reasons"] = [str(exc)]
                if "recovery_verification" in attempt:
                    attempt["recovery_verification"]["failure"] = str(exc)
                persist()
            finally:
                try:
                    attempt["cleanup"] = control.cleanup(lab)
                except (LabError, OSError, ValueError) as exc:
                    attempt["recovered"] = False
                    attempt["status"] = "recovery_failed"
                    attempt.setdefault("reasons", []).append(str(exc))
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
        elif attempt["status"] == "recovery_failed":
            _, reasons, evidence = assess(case, captured, items, attempt)
            attempt["evidence"] = evidence
            attempt["reasons"] = list(dict.fromkeys(attempt.get("reasons", []) + reasons))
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
        if valid_attempt(entry):
            continue
        if attempts and attempts[-1]["status"] == "running":
            attempts[-1]["status"] = "interrupted"
            attempts[-1].setdefault("reasons", []).append("Previous controller stopped before finalization")
            dataset.persist()
            dataset.log("reconciled", case, attempts[-1])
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
            dataset.persist()
            try:
                control.cleanup(lab)
            except (LabError, OSError, ValueError) as exc:
                attempt["reasons"].append(f"Cleanup failed: {exc}")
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


def diagnose_revision(lab, store, dataset, source_run_id):
    """Reproduce exactly one saved revision case without modifying its research checkpoint."""
    source = str(source_run_id)
    case = next((case for case in dataset.cases if case.family == "revision"
                 and any(attempt["run_id"] == source
                         for attempt in dataset.state["cases"][case.key]["attempts"])), None)
    if case is None:
        raise LabError("Select a recorded revision attempt from the specified checkpoint")
    attempt = {"run_id": str(uuid4()), "status": "running", "started_at": now(),
               "config_hash": case.key}
    checkpoint = store.root / "experiments" / "v1" / "diagnostics" / f"{attempt['run_id']}.json"
    result = {"schema_version": 1, "purpose": "revision_recovery_diagnostic",
              "source_profile": dataset.profile, "source_seed": dataset.seed,
              "source_run_id": source, "config": case.model_dump(mode="json"), "attempt": attempt}

    def persist():
        save(checkpoint, result)

    persist()
    try:
        if not lab.preflight()["ready"]:
            raise LabError("Lab preflight failed; run lab up")
        control.cleanup(lab)
        if not workflow.status(lab)["ready"]:
            raise LabError("Lab readiness check failed")
        perform(lab, store, case, attempt, persist, retain=False)
    except KeyboardInterrupt:
        attempt.update(status="interrupted", reasons=["Diagnostic interrupted"])
        persist()
    except (LabError, OSError, ValueError) as exc:
        attempt.update(status="recovery_failed", reasons=[str(exc)])
        persist()
    finally:
        if not attempt.get("cleanup"):
            try:
                attempt["cleanup"] = control.cleanup(lab)
            except (LabError, OSError, ValueError) as exc:
                attempt["status"] = "recovery_failed"
                attempt.setdefault("reasons", []).append(f"Diagnostic cleanup failed: {exc}")
        try:
            result["lab_ready"] = workflow.status(lab)["ready"]
        except (LabError, OSError, ValueError) as exc:
            result["lab_ready"] = False
            attempt.setdefault("reasons", []).append(f"Final lab readiness failed: {exc}")
        if not result["lab_ready"]:
            attempt["status"] = "recovery_failed"
        attempt.setdefault("completed_at", now())
        persist()
    return {"checkpoint": str(checkpoint), **result}


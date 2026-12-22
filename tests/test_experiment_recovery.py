"""Focused recovery, lock and evaluation regressions; no live cluster required."""
import json
import subprocess
import sys
import time
from contextlib import nullcontext
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

import pytest

from kubemind_nexus.cli import main
from kubemind_nexus.experiments import control, quality, report, runner
from kubemind_nexus.experiments.checkpoint import Dataset, locked
from kubemind_nexus.experiments.plan import matrix
from kubemind_nexus.experiments.quality import phase_items
from kubemind_nexus.lab import prometheus
from kubemind_nexus.lab.infrastructure import LabError, SERVICES
from kubemind_nexus.models import Measurement, Metric, Service, Source, Span, UNITS, WorkloadState
from kubemind_nexus.replay import Snapshot
from kubemind_nexus.simulation import EPOCH, SimulationConfig, generate
from kubemind_nexus.storage import Store


def test_lock_file_is_not_stale_ownership_and_releases_after_exception(tmp_path):
    state = tmp_path / "lab"
    state.mkdir()
    path = state / "experiment-lock.sqlite"
    path.touch()
    with pytest.raises(KeyboardInterrupt), locked(state, timeout=.05):
        raise KeyboardInterrupt
    assert path.exists()
    with pytest.raises(RuntimeError), locked(state, timeout=.05):
        raise RuntimeError("controller failed")
    with locked(state, timeout=.05):
        with pytest.raises(LabError, match="controller holds"):
            with locked(state, timeout=.05):
                pass
    with locked(state, timeout=.05):
        assert path.exists()


def test_lock_released_when_process_exits_without_cleanup(tmp_path):
    state = tmp_path / "lab"
    ready = tmp_path / "acquired"
    script = (
        "import sys,time; from pathlib import Path; "
        "from kubemind_nexus.experiments.checkpoint import locked\n"
        "with locked(Path(sys.argv[1])):\n"
        " Path(sys.argv[2]).touch()\n"
        " time.sleep(60)\n"
    )
    proc = subprocess.Popen([sys.executable, "-c", script, str(state), str(ready)],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        deadline = time.monotonic() + 10
        while not ready.exists() and proc.poll() is None and time.monotonic() < deadline:
            time.sleep(.05)
        assert ready.exists(), "Child failed to acquire the OS lock"
        with pytest.raises(LabError, match="controller holds"):
            with locked(state, timeout=.05):
                pass
    finally:
        if proc.poll() is None:
            proc.terminate()
        proc.communicate(timeout=10)
    with locked(state, timeout=.1):
        assert (state / "experiment-lock.sqlite").exists()


def test_lock_open_failure_is_not_a_controller_conflict(tmp_path):
    (tmp_path / "experiment-lock.sqlite").mkdir()
    with pytest.raises(LabError, match="could not be opened"):
        with locked(tmp_path, timeout=.05):
            pass


class FakeDeployment:
    def __init__(self, state):
        self.state = state
        self.obj = {
            "metadata": {"uid": "payment-uid", "generation": 1,
                         "annotations": {control.REVISION_ANNOTATION: "7"}},
            "spec": {"replicas": 1, "template": {"spec": {"containers": [
                {"name": "payment", "image": "local", "env": [{"name": "SERVICE_ROLE", "value": "payment"}]},
            ]}}},
            "status": {"observedGeneration": 1, "replicas": 1, "updatedReplicas": 1,
                       "readyReplicas": 1, "availableReplicas": 1},
        }
        self.wait_failures = 0
        self.lost_response = False
        self.removals = 0

    def read(self, target):
        assert target == "payment"
        return deepcopy(self.obj)

    def kubectl(self, *args, **kwargs):
        if args[:2] == ("rollout", "status"):
            if self.wait_failures:
                self.wait_failures -= 1
                raise LabError("temporary rollout watch timeout")
            self.obj["status"]["observedGeneration"] = self.obj["metadata"]["generation"]
            return "ready"
        assert args[:3] == ("set", "env", "deployment/payment")
        env = self.obj["spec"]["template"]["spec"]["containers"][0]["env"]
        if args[3].endswith("-"):
            self.removals += 1
            env[:] = [item for item in env if item["name"] not in control.VARIANT_KEYS]
        else:
            env.extend({"name": token.split("=", 1)[0], "value": token.split("=", 1)[1]}
                       for token in args[3:])
        self.obj["metadata"]["generation"] += 1
        self.obj["metadata"]["annotations"][control.REVISION_ANNOTATION] = str(
            int(self.obj["metadata"]["annotations"][control.REVISION_ANNOTATION])+1)
        if self.lost_response and args[3].endswith("-"):
            self.lost_response = False
            raise LabError("rollback response lost after Kubernetes applied it")
        return "updated"


def test_restore_verifies_template_waits_and_reconciles_lost_response(tmp_path, monkeypatch):
    lab = FakeDeployment(tmp_path)
    monkeypatch.setattr(control, "deployment", lambda lab, target: lab.read(target))
    monkeypatch.setattr(control.time, "sleep", lambda _: None)
    original = control.template_hash(lab.read("payment"))
    lab.wait_failures = 1
    applied = control.rollout(lab, "payment", True)
    assert applied["revision"] == "8"
    assert applied["readiness"]["attempts"] == 2
    lab.lost_response = True
    lab.wait_failures = 1
    restored = control.restore(lab, "payment")
    assert restored["restored_revision"] == "9"
    assert restored["baseline_template_sha256"] == restored["restored_template_sha256"] == original
    assert restored["template_verified"] and restored["readiness"]["attempts"] == 2
    assert len(restored["transient_mutation_failures"]) == 1
    assert lab.removals == 1
    assert not (tmp_path / "experiment-rollback-payment.json").exists()
    assert control.restore(lab, "payment") is None


def test_restore_rejects_unrelated_template_change(tmp_path, monkeypatch):
    lab = FakeDeployment(tmp_path)
    monkeypatch.setattr(control, "deployment", lambda lab, target: lab.read(target))
    control.rollout(lab, "payment", True)
    lab.obj["spec"]["template"]["spec"]["containers"][0]["image"] = "some-other-image"
    with pytest.raises(LabError, match="Unrelated deployment template changed"):
        control.restore(lab, "payment")
    assert lab.removals == 0
    assert (tmp_path / "experiment-rollback-payment.json").exists()


def test_interrupted_restore_keeps_journal_until_verified(tmp_path, monkeypatch):
    lab = FakeDeployment(tmp_path)
    monkeypatch.setattr(control, "deployment", lambda lab, target: lab.read(target))
    monkeypatch.setattr(control.time, "sleep", lambda _: None)
    control.rollout(lab, "payment", True)
    lab.wait_failures = 3
    with pytest.raises(LabError, match="readiness failed"):
        control.restore(lab, "payment")
    assert not control.variant_env(lab.read("payment"))
    assert (tmp_path / "experiment-rollback-payment.json").exists()
    restored = control.restore(lab, "payment")
    assert restored["template_verified"] and lab.removals == 1


def test_freshness_uses_raw_scrape_timestamp_not_query_time(monkeypatch):
    now = datetime.now(UTC)
    after = now - timedelta(seconds=8)
    samples = [{"metric": {"service": service}, "value": [now.timestamp(), str(now.timestamp()-2)]}
               for service in SERVICES]
    samples[-1]["value"][1] = str(now.timestamp()-40)
    monkeypatch.setattr(prometheus, "scrape_health", lambda _: dict.fromkeys(SERVICES, True))
    monkeypatch.setattr(prometheus, "get_json", lambda *args, **kwargs: {
        "status": "success", "data": {"resultType": "vector", "result": samples}})
    result = prometheus.recovery_freshness("unused", after)
    assert not result["ready"] and not result["samples"]["payment"]["fresh"]
    samples[-1]["value"][1] = str(now.timestamp()-2)
    assert prometheus.recovery_freshness("unused", after)["ready"]


@pytest.mark.parametrize("permanent_failure", [False, True])
def test_stabilization_separates_rollout_errors_and_rejects_stale_scrapes(monkeypatch, permanent_failure):
    case = next(case for case in matrix("full") if case.family == "revision" and case.target == "payment")
    attempt = {"recovery_verification": {"stage": "rollback"}}
    calls = []

    def traffic_window(base, case, name, duration, index, stop):
        calls.append(name)
        return {"window": [EPOCH.isoformat(), (EPOCH+timedelta(seconds=duration)).isoformat()],
                "traffic": {"total": 25, "successful": 22 if name == "transition" else 25,
                            "failed": 3 if name == "transition" else 0, "median_ms": 31,
                            "duration_seconds": duration}}

    monkeypatch.setattr(runner, "traffic_window", traffic_window)
    monkeypatch.setattr(runner, "ready", lambda lab: True)
    freshness_calls = []

    def freshness(base, newer_than):
        freshness_calls.append(newer_than)
        return {"ready": not permanent_failure and len(freshness_calls) == 2}

    monkeypatch.setattr(prometheus, "recovery_freshness", freshness)
    lab = SimpleNamespace(forward=lambda *args: nullcontext("unused"))
    stop = SimpleNamespace(is_set=lambda: False, wait=lambda _: False)
    if permanent_failure:
        with pytest.raises(LabError, match="stabilization failed"):
            runner.stabilize_revision(lab, "unused", case, attempt, {"median_ms": 31}, lambda: None, stop)
    else:
        runner.stabilize_revision(lab, "unused", case, attempt, {"median_ms": 31}, lambda: None, stop)
    gate = attempt["recovery_verification"]["stabilization"]
    assert gate["transition"]["traffic"]["failed"] == 3
    assert gate["passed"] is not permanent_failure
    assert calls == ["transition", "stabilization", "stabilization"]
    assert len(gate["checks"]) == 2 and gate["checks"][0]["issues"]


def test_whole_span_recovery_window_does_not_include_incident_span():
    _, points, _ = generate(SimulationConfig())
    span = next(p for p in points if isinstance(p, Span) and p.start_time < p.end_time)
    bounds = [(span.start_time + (span.end_time-span.start_time)/2).isoformat(),
              span.end_time.isoformat()]
    assert phase_items([span], bounds) == [span]
    assert phase_items([span], bounds, whole_spans=True) == []


def test_verified_recovery_does_not_make_partial_capture_valid(monkeypatch):
    case = next(c for c in matrix("full") if c.family == "revision" and c.target == "payment")
    run_id = uuid4()
    windows = {"baseline": [EPOCH.isoformat(), (EPOCH+timedelta(seconds=45)).isoformat()],
               "incident": [(EPOCH+timedelta(seconds=50)).isoformat(),
                            (EPOCH+timedelta(seconds=90)).isoformat()],
               "recovery": [(EPOCH+timedelta(seconds=140)).isoformat(),
                            (EPOCH+timedelta(seconds=180)).isoformat()]}
    items = []
    for phase, rev in zip(windows, ("7", "8", "9")):
        at = datetime.fromisoformat(windows[phase][0])+timedelta(seconds=1)
        for offset in range(8):
            stamp = at+timedelta(seconds=offset*4)
            common = {"run_id": run_id, "event_time": stamp, "observed_at": stamp,
                      "namespace": "kubemind-lab", "provenance": "offline-fixture"}
            items.append(Service(**common, observation_id=uuid4(), source=Source.KUBERNETES,
                                 service="payment", deployment="payment", version="1",
                                 workload=WorkloadState(pod_uid="pod", container="payment",
                                                         container_state="running", ready=True,
                                                         phase="Running", restart_count=0, revision=rev)))
            for service in ("gateway", "payment"):
                for measurement in (Measurement.ERROR, Measurement.LATENCY):
                    items.append(Metric(**common, observation_id=uuid4(), source=Source.PROMETHEUS,
                                        service=service, measurement=measurement, value=1.0,
                                        unit=UNITS[measurement]))

    def summary(points, service):
        revision = next(item.workload.revision for item in points if isinstance(item, Service))
        return {"requests": 100, "error_rate": 0, "median_ms": 251 if revision == "8" else 1.5,
                "cpu_samples": 8, "rss_median": 64*1024*1024}

    monkeypatch.setattr(quality, "summary", summary)
    monkeypatch.setattr(quality, "relationships", lambda _: ([], 1))
    # A sub-millisecond wall clock adjustment does not negate a full 35-second
    # monotonic clean traffic window with fresh scrape evidence.
    clean_start = EPOCH+timedelta(seconds=100)
    clean_end = clean_start+timedelta(seconds=34.998)
    attempt = {"recovered": True, "applied": True, "windows": windows,
               "intervention_start": windows["incident"][0], "intervention_end": windows["incident"][1],
               "rollout": {"revision": "8"}, "recovery_verification": {
                   "rollback": {"template_verified": True, "restored_revision": "9"},
                   "stabilization": {"passed": True, "required_clean_seconds": 35,
                                     "verified_at": (clean_end+timedelta(seconds=1)).isoformat(),
                                     "checks": [{"window": [clean_start.isoformat(), clean_end.isoformat()],
                                                 "traffic": {"duration_seconds": 35.0}, "issues": [],
                                                 "freshness": {"ready": True}}]}}}
    recording = SimpleNamespace(status="partial", streams={})
    run = SimpleNamespace(source=Source.LOCAL_KUBERNETES, recording=recording)
    status, _, evidence = quality.assess(case, run, items, attempt)
    assert status == "limited_telemetry" and evidence["recovery_verified"]
    recording.status = "complete"
    assert quality.assess(case, run, items, attempt)[0] == "valid"
    attempt["recovery_verification"]["stabilization"]["checks"][0]["traffic"]["duration_seconds"] = 34
    assert quality.assess(case, run, items, attempt)[0] == "recovery_failed"


def test_profile_and_resume_preserve_valid_attempt_and_retry_failure(tmp_path, monkeypatch):
    store = Store(tmp_path)
    dataset = Dataset(store.root, "smoke", 43)
    first, failed, pending = dataset.cases
    entries = dataset.state["cases"]
    valid = {"run_id": str(uuid4()), "status": "valid"}
    failed_attempt = {"run_id": str(uuid4()), "status": "recovery_failed"}
    entries[first.key]["attempts"] = [valid, failed_attempt.copy()]
    entries[failed.key]["attempts"] = [failed_attempt]
    entries[pending.key]["attempts"] = [{"run_id": str(uuid4()), "status": "running"}]
    dataset.persist()
    pilot = Dataset(store.root, "pilot", 42)
    pilot.persist()
    with pytest.raises(LabError, match="No saved checkpoint"):
        Dataset(store.root, "full", 99, require_existing=True)
    assert Dataset(store.root).profile == "pilot"
    reopened = Dataset(store.root, "smoke", 43, require_existing=True)
    calls = []
    monkeypatch.setattr(control, "cleanup", lambda lab: {})
    monkeypatch.setattr(runner.workflow, "status", lambda lab: {"ready": True})

    def perform(lab, store, case, attempt, persist, retain):
        calls.append(case.key)
        attempt.update(status="valid", recovered=True)
        persist()

    monkeypatch.setattr(runner, "perform", perform)
    lab = SimpleNamespace(preflight=lambda: {"ready": True})
    assert runner.execute(lab, store, reopened, retry_failed=True)["valid"] == 3
    assert calls == [failed.key, pending.key]
    attempts = reopened.state["cases"]
    assert attempts[first.key]["attempts"] == [valid, failed_attempt]
    assert attempts[failed.key]["attempts"][0] == failed_attempt
    assert attempts[pending.key]["attempts"][0]["status"] == "interrupted"
    assert reopened.split()[first.key]["run_ids"] == [valid["run_id"]]
    assert Dataset(store.root, "pilot", 42).counts()["pending"] == 10


def test_transient_anomaly_can_be_detected_without_final_diagnosis():
    row = {"root": "checkout", "severity": [], "earliest": ["gateway"],
           "healthy_seconds": 0, "healthy_alerts": 0, "detection_seconds": 5.959799,
           "severity_execution_ms": 1, "earliest_execution_ms": 2}
    result = report.aggregate([row], "severity")
    assert result["diagnoses_available"] == 0 and result["diagnostic_misses"] == 1
    assert result["anomaly_detected"] == 1 and result["anomaly_misses"] == 0
    assert result["mean_first_anomaly_detection_seconds"] == 5.959799
    assert result["mean_first_detection_seconds"] is None and result["timed_diagnoses"] == 0
    assert report.aggregate([row], "earliest")["mean_first_detection_seconds"] == 5.959799
    no_alert = row | {"detection_seconds": None, "earliest": []}
    missing = report.aggregate([no_alert], "earliest")
    assert missing["anomaly_misses"] == 1 and missing["mean_first_anomaly_detection_seconds"] is None


def test_predictions_include_exact_horizon_when_between_grid_ticks(monkeypatch):
    run, _, _ = generate(SimulationConfig())
    at = run.created_at + timedelta(seconds=7)
    monkeypatch.setattr(report, "investigate", lambda snapshot: SimpleNamespace(
        suspects=[SimpleNamespace(service="payment")] if snapshot.at == at else []))
    result = report.predictions(Snapshot(run, at, ()))
    assert result["severity"] == result["earliest"] == ["payment"]
    assert result["alerts"] == [at]


def test_explicit_cli_selection_and_diagnostic_checkpoint_isolation(tmp_path, monkeypatch, capsys):
    store = Store(tmp_path)
    full = Dataset(store.root, "full")
    case = next(case for case in full.cases if case.family == "revision")
    failed_id = str(uuid4())
    full.state["cases"][case.key]["attempts"] = [{"run_id": failed_id, "status": "recovery_failed"}]
    full.persist()
    Dataset(store.root, "pilot", 42).persist()
    original = full.path.read_bytes(), full.latest.read_bytes()
    assert main(["--data-dir", str(tmp_path), "experiments", "status",
                 "--profile", "full", "--seed", "42"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["profile"] == "full" and result["seed"] == 42 and result["invalid"] == 1
    monkeypatch.setattr(control, "cleanup", lambda lab: {})
    monkeypatch.setattr(runner.workflow, "status", lambda lab: {"ready": True})
    monkeypatch.setattr(runner, "perform", lambda lab, store, case, attempt, persist, retain:
                        attempt.update(status="valid", cleanup={"payment": {}}, recovered=True))
    lab = SimpleNamespace(preflight=lambda: {"ready": True})
    outcome = runner.diagnose_revision(lab, store, full, failed_id)
    assert outcome["attempt"]["status"] == "valid" and outcome["attempt"]["run_id"] != failed_id
    assert outcome["source_run_id"] == failed_id and "diagnostics" in outcome["checkpoint"]
    assert (full.path.read_bytes(), full.latest.read_bytes()) == original

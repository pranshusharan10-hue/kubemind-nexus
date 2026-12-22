"""Only the project's own allowlisted deployments can be changed."""
import hashlib
import json
import time
from copy import deepcopy
from datetime import UTC, datetime

from ..lab.http import get_json
from ..lab.infrastructure import Lab, LabError, PART_OF
from .checkpoint import load, save
from .plan import TARGETS

VARIANT_KEYS = ("APP_VARIANT", "APP_VARIANT_UNTIL")
REVISION_ANNOTATION = "deployment.kubernetes.io/revision"


def deployment(lab: Lab, target: str):
    if target not in TARGETS:
        raise LabError("Unauthorized experiment target")
    lab.verify()
    obj = json.loads(lab.kubectl("get", "deployment", target, "-o", "json"))
    if (obj["metadata"].get("labels", {}).get("app.kubernetes.io/part-of") != PART_OF
            or obj["metadata"]["name"] != target
            or obj["spec"]["template"]["spec"]["containers"][0]["name"] != target
            or obj["spec"]["replicas"] != 1):
        raise LabError("Unexpected target deployment identity")
    return obj


def control(lab, target, path, payload=None):
    deployment(lab, target)
    with lab.forward(target, 8081) as base:
        deployment(lab, target)
        return get_json(base, path, payload=payload)


def variant_env(obj):
    env = obj["spec"]["template"]["spec"]["containers"][0].get("env", [])
    return {item["name"]: item.get("value") for item in env if item["name"] in VARIANT_KEYS}


def template_hash(obj, *, remove_variant=False):
    template = deepcopy(obj["spec"]["template"])
    container = template["spec"]["containers"][0]
    if remove_variant:
        container["env"] = [item for item in container.get("env", [])
                            if item["name"] not in VARIANT_KEYS]
    if not container.get("env"):
        container.pop("env", None)
    return hashlib.sha256(json.dumps(template, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def revision(obj):
    return obj["metadata"].get("annotations", {}).get(REVISION_ANNOTATION)


def deployment_ready(obj):
    status = obj.get("status", {})
    desired = obj["spec"]["replicas"]
    return (status.get("observedGeneration", 0) >= obj["metadata"]["generation"]
            and all(status.get(key, 0) == desired for key in
                    ("replicas", "updatedReplicas", "readyReplicas", "availableReplicas"))
            and status.get("unavailableReplicas", 0) == 0)


def wait_ready(lab, target, uid):
    """Bounded rollout waits with readback of the current observed generation."""
    failures = []
    for attempt in range(3):
        try:
            lab.kubectl("rollout", "status", f"deployment/{target}", "--timeout=20s", timeout=30)
            obj = deployment(lab, target)
        except LabError as exc:
            failures.append(str(exc))
        else:
            if obj["metadata"]["uid"] != uid:
                raise LabError("Deployment ownership changed during rollout")
            if deployment_ready(obj):
                return obj, {"attempts": attempt+1, "transient_failures": failures,
                             "generation": obj["metadata"]["generation"],
                             "observed_generation": obj["status"]["observedGeneration"],
                             "ready_replicas": obj["status"]["readyReplicas"],
                             "available_replicas": obj["status"]["availableReplicas"]}
            failures.append("Current deployment generation is not fully ready")
        if attempt < 2:
            time.sleep(2**(attempt+1))
    raise LabError(f"{target} rollout readiness failed after three attempts: {', '.join(failures)}")


def verify_journal(obj, entry):
    if obj["metadata"]["uid"] != entry["uid"]:
        raise LabError("Rollout ownership changed; refusing restore")
    expected = dict(zip(VARIANT_KEYS, (entry["variant"], entry["deadline"])))
    env = variant_env(obj)
    if env and env != expected:
        raise LabError("Rollout configuration changed; refusing restore")
    original = entry.get("baseline_template_sha256")
    if original and template_hash(obj, remove_variant=True) != original:
        raise LabError("Unrelated deployment template changed; refusing restore")
    return bool(env)


def rollout(lab, target, faulty):
    obj = deployment(lab, target)
    journal = lab.state / f"experiment-rollback-{target}.json"
    if journal.exists():
        raise LabError("Unreconciled rollout; run cleanup")
    if variant_env(obj):
        raise LabError("Existing variant configuration must be reconciled")
    variant = "b" if faulty else "c"
    deadline = str(time.time()+120)
    entry = {"uid": obj["metadata"]["uid"], "variant": variant, "deadline": deadline,
             "baseline_template_sha256": template_hash(obj), "previous_revision": revision(obj)}
    save(journal, entry)
    if verify_journal(deployment(lab, target), entry):
        raise LabError("Variant changed while preparing rollout")
    lab.kubectl("set", "env", f"deployment/{target}", f"APP_VARIANT={variant}",
                f"APP_VARIANT_UNTIL={deadline}")
    current, readiness = wait_ready(lab, target, entry["uid"])
    if not verify_journal(current, entry):
        raise LabError("Requested rollout variant missing")
    applied = revision(current)
    if applied is None or applied == entry["previous_revision"]:
        raise LabError("Rollout did not advance the deployment revision")
    entry["applied_revision"] = applied
    save(journal, entry)
    return {"revision": applied, "previous_revision": entry["previous_revision"],
            "baseline_template_sha256": entry["baseline_template_sha256"], "readiness": readiness}


def restore(lab, target):
    if target not in TARGETS:
        raise LabError("Unauthorized experiment target")
    journal = lab.state / f"experiment-rollback-{target}.json"
    if not journal.exists():
        return
    entry = load(journal)
    # Re-read rather than blindly retrying a mutation whose response may have timed out.
    failures = []
    for attempt in range(3):
        current = deployment(lab, target)
        if not verify_journal(current, entry):
            break
        try:
            lab.kubectl("set", "env", f"deployment/{target}", "APP_VARIANT-", "APP_VARIANT_UNTIL-")
            break
        except LabError as exc:
            failures.append(str(exc))
            if attempt < 2:
                time.sleep(2**(attempt+1))
    current, readiness = wait_ready(lab, target, entry["uid"])
    if verify_journal(current, entry):
        raise LabError(f"Rollback did not remove the application variant: {', '.join(failures)}")
    restored = revision(current)
    if entry.get("applied_revision") and restored == entry["applied_revision"]:
        raise LabError("Rollback did not advance the deployment revision")
    original = entry.get("baseline_template_sha256")
    if original and template_hash(current) != original:
        raise LabError("Restored deployment template differs from pre-intervention template")
    evidence = {"target": target, "previous_revision": entry.get("previous_revision"),
                "intervention_revision": entry.get("applied_revision"), "restored_revision": restored,
                "baseline_template_sha256": original, "restored_template_sha256": template_hash(current),
                "template_verified": original is not None, "readiness": readiness,
                "transient_mutation_failures": failures, "verified_at": datetime.now(UTC).isoformat()}
    journal.unlink()
    return evidence


def cleanup(lab):
    states = {}
    failures = []
    for target in TARGETS:
        try:
            restored = restore(lab, target)
            states[target] = control(lab, target, "/clear", {})
            if restored:
                states[target]["rollback"] = restored
            if states[target]["active"] or states[target]["allocated_mib"]:
                raise LabError("Intervention remains active")
        except (LabError, OSError, ValueError) as exc:
            failures.append(f"{target}: {exc}")
    if failures:
        raise LabError("Cleanup failed: " + ", ".join(failures))
    return states


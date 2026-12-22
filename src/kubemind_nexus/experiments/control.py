"""Only the project's own allowlisted deployments can be changed."""
import json
import time

from ..lab.http import get_json
from ..lab.infrastructure import Lab, LabError, PART_OF
from .checkpoint import load, save
from .plan import TARGETS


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


def rollout(lab, target, faulty):
    obj = deployment(lab, target)
    journal = lab.state / f"experiment-rollback-{target}.json"
    if journal.exists():
        raise LabError("Unreconciled rollout; run cleanup")
    env = obj["spec"]["template"]["spec"]["containers"][0].get("env", [])
    if any(e["name"] in ("APP_VARIANT", "APP_VARIANT_UNTIL") for e in env):
        raise LabError("Existing variant configuration must be reconciled")
    variant = "b" if faulty else "c"
    deadline = str(time.time()+120)
    save(journal, {"uid": obj["metadata"]["uid"], "variant": variant, "deadline": deadline})
    deployment(lab, target)
    lab.kubectl("set", "env", f"deployment/{target}", f"APP_VARIANT={variant}",
                f"APP_VARIANT_UNTIL={deadline}")
    lab.kubectl("rollout", "status", f"deployment/{target}", "--timeout=60s", timeout=80)
    previous = obj["metadata"].get("annotations", {}).get("deployment.kubernetes.io/revision")
    revision = deployment(lab, target)["metadata"]["annotations"].get("deployment.kubernetes.io/revision")
    if revision is None or revision == previous:
        raise LabError("Rollout did not advance the deployment revision")
    return {"revision": revision, "previous_revision": previous}


def restore(lab, target):
    journal = lab.state / f"experiment-rollback-{target}.json"
    if not journal.exists():
        return
    obj = deployment(lab, target)
    entry = load(journal)
    if obj["metadata"]["uid"] != entry["uid"]:
        raise LabError("Rollout ownership changed; refusing restore")
    env = {e["name"]: e.get("value") for e in obj["spec"]["template"]["spec"]["containers"][0].get("env", [])}
    if "APP_VARIANT" in env or "APP_VARIANT_UNTIL" in env:
        if env.get("APP_VARIANT") != entry["variant"] or env.get("APP_VARIANT_UNTIL") != entry["deadline"]:
            raise LabError("Rollout configuration changed; refusing restore")
        deployment(lab, target)
        lab.kubectl("set", "env", f"deployment/{target}", "APP_VARIANT-", "APP_VARIANT_UNTIL-")
    lab.kubectl("rollout", "status", f"deployment/{target}", "--timeout=60s", timeout=80)
    journal.unlink()


def cleanup(lab):
    states = {}
    failures = []
    for target in TARGETS:
        try:
            restore(lab, target)
            states[target] = control(lab, target, "/clear", {})
            if states[target]["active"] or states[target]["allocated_mib"]:
                raise LabError("Intervention remains active")
        except (LabError, OSError, ValueError) as exc:
            failures.append(f"{target}: {exc}")
    if failures:
        raise LabError("Cleanup failed: " + ", ".join(failures))
    return states


"""Read-only namespace polling and safe workload/event normalization."""

from datetime import UTC, datetime
from uuid import UUID, uuid5

from ..models import KubernetesEvent, Measurement, Metric, Service, Source, WorkloadState, UNITS
from .infrastructure import NAMESPACE, SERVICES, LabError, json_command

LABEL = "app.kubernetes.io/name"
SAFE_REASONS = {
    "Scheduled", "Pulling", "Pulled", "Created", "Started", "Killing", "Unhealthy",
    "BackOff", "Failed", "FailedScheduling", "FailedMount", "FailedCreate",
    "SuccessfulCreate", "SuccessfulDelete", "ScalingReplicaSet", "FailedCreatePodSandBox",
}


def normalize(payload: dict, run_id: UUID, observed_at: datetime) -> tuple[list, list[str]]:
    items = payload["items"]
    by_kind = {}
    for item in items:
        if item.get("metadata", {}).get("namespace") == NAMESPACE:
            by_kind.setdefault(item["kind"], []).append(item)
    deployments = {d["metadata"]["name"]: d for d in by_kind.get("Deployment", [])}
    replicas = {r["metadata"]["name"]: r for r in by_kind.get("ReplicaSet", [])}
    network = {s["metadata"]["name"]: s for s in by_kind.get("Service", [])}
    pod_services = {}
    replica_services = {}
    for name, rs in replicas.items():
        owners = rs["metadata"].get("ownerReferences", [])
        replica_services[name] = next((o["name"] for o in owners if o["kind"] == "Deployment"), None)
    result = []
    issues = []
    restart_totals = {}
    for pod in by_kind.get("Pod", []):
        meta = pod["metadata"]
        service = meta.get("labels", {}).get(LABEL)
        owners = meta.get("ownerReferences", [])
        rs = next((owner["name"] for owner in owners if owner["kind"] == "ReplicaSet"), None)
        if service not in SERVICES or replica_services.get(rs) != service:
            continue
        pod_services[meta["name"]] = service
        deployment = deployments.get(service)
        if not deployment:
            issues.append(f"{service}: deployment metadata unavailable")
            continue
        status = pod.get("status", {})
        containers = {c["name"]: c for c in status.get("containerStatuses", [])}
        for spec in pod["spec"]["containers"]:
            if spec["name"] != service:
                continue
            container = containers.get(spec["name"])
            if container is None:
                issues.append(f"{service}: container status unavailable")
                continue
            resource = spec.get("resources", {})
            available = deployment.get("status", {}).get("availableReplicas", 0)
            selector = network.get(service, {}).get("spec", {}).get("selector", {})
            matched = bool(selector) and all(meta["labels"].get(k) == v for k, v in selector.items())
            revision = deployment["metadata"].get("annotations", {}).get("deployment.kubernetes.io/revision")
            state = next(iter(container.get("state", {})), "unknown")
            state = state if state in ("running", "waiting", "terminated") else "unknown"
            workload = WorkloadState(
                pod_uid=meta["uid"], container=spec["name"], container_state=state,
                ready=container["ready"], phase=status.get("phase", "Unknown"),
                restart_count=container["restartCount"], available_replicas=available,
                desired_replicas=deployment["spec"].get("replicas", 1),
                revision=revision, requests=resource.get("requests", {}),
                limits=resource.get("limits", {}), network_service=service if matched else None,
            )
            result.append(Service(
                observation_id=uuid5(run_id, f"pod:{meta['uid']}:{observed_at.isoformat()}"),
                run_id=run_id, source=Source.KUBERNETES, provenance="kubernetes-pod-state-v1",
                event_time=observed_at, observed_at=observed_at, namespace=NAMESPACE,
                service=service, deployment=service, pod=meta["name"],
                version=meta["labels"].get("app.kubernetes.io/version", "unknown"),
                workload=workload,
            ))
            restart_totals[service] = restart_totals.get(service, 0) + container["restartCount"]
    for service, count in restart_totals.items():
        result.append(Metric(
            observation_id=uuid5(run_id, f"restart:{service}:{observed_at.isoformat()}"),
            run_id=run_id, source=Source.KUBERNETES, provenance="kubernetes-pod-state-v1",
            event_time=observed_at, observed_at=observed_at, namespace=NAMESPACE, service=service,
            measurement=Measurement.RESTARTS, value=float(count), unit=UNITS[Measurement.RESTARTS],
        ))
    for item in by_kind.get("Event", []):
        ref = item.get("involvedObject", {})
        kind, name = ref.get("kind"), ref.get("name")
        service = (pod_services.get(name) if kind == "Pod" else
                   replica_services.get(name) if kind == "ReplicaSet" else
                   name if kind in ("Service", "Deployment") else None)
        if service not in SERVICES or item.get("type") not in ("Normal", "Warning"):
            continue
        raw_time = (item.get("series", {}).get("lastObservedTime") or item.get("eventTime")
                    or item.get("lastTimestamp") or item["metadata"].get("creationTimestamp"))
        try:
            parsed = datetime.fromisoformat(raw_time)
            if parsed.tzinfo is None or parsed.utcoffset() is None:
                raise ValueError("Naive event timestamp")
            event = parsed.astimezone(UTC)
            if event > observed_at:
                raise ValueError("Future event")
        except (ValueError, TypeError, AttributeError):
            issues.append("Kubernetes event timestamp invalid or clock ahead")
            continue
        reason = item.get("reason")
        reason = reason if reason in SAFE_REASONS else "Other"
        # Free-form messages may contain URLs, credentials or arbitrary workload text.
        # Retain only the safe reason and the identified resource.
        result.append(KubernetesEvent(
            observation_id=uuid5(run_id, f"event:{item['metadata']['uid']}:{event.isoformat()}"),
            run_id=run_id, event_time=event, observed_at=observed_at,
            source=Source.KUBERNETES, provenance="kubernetes-core-events-v1",
            service=service, namespace=NAMESPACE, resource_kind=kind, resource_identity=name,
            event_type=item["type"], reason=reason,
            sanitized_message=f"Kubernetes reported {reason} for {kind}.",
        ))
    if set(restart_totals) != set(SERVICES):
        issues.append("Workload metadata missing for one or more services")
    if not any(isinstance(item, KubernetesEvent) for item in result):
        issues.append("No Kubernetes events currently retained")
    return result, issues


def collect(args: list[str], run_id: UUID) -> tuple[list, list[str]]:
    payload = json_command([*args, "get", "pods,deployments,replicasets,services,events", "-o", "json"],
                           timeout=25)
    if "items" not in payload:
        raise LabError("Kubernetes did not return resource lists")
    return normalize(payload, run_id, datetime.now(UTC))


from datetime import datetime

from .anomaly import Finding, Status, detect
from .models import Contract
from .replay import Snapshot


class Suspect(Contract):
    service: str
    severity: float
    findings: tuple[Finding, ...]


class Investigation(Contract):
    algorithm: str = "statistical-baseline-v1"
    timestamp: datetime
    status: Status
    suspects: tuple[Suspect, ...]
    findings: tuple[Finding, ...]
    evidence_completeness: float
    limitations: tuple[str, ...] = (
        "Severity is a heuristic deviation score, not a calibrated probability.",
        "Ranking identifies anomalous services; causality is unproven.",
        "Missing telemetry can obscure the origin of an incident.",
    )


def investigate(snapshot: Snapshot) -> Investigation:
    findings = detect(snapshot)
    suspects = []
    for service in sorted({finding.service for finding in findings}):
        anomalies = tuple(f for f in findings if f.service == service and f.status == Status.ANOMALY)
        if anomalies:
            suspects.append(Suspect(service=service, severity=max(f.severity for f in anomalies),
                                    findings=anomalies))
    suspects.sort(key=lambda suspect: (-suspect.severity, suspect.service))
    complete = sum(f.status in (Status.HEALTHY, Status.ANOMALY) for f in findings)
    if suspects:
        status = Status.ANOMALY
    elif any(f.status == Status.MISSING for f in findings):
        status = Status.MISSING
    elif not findings or any(f.status == Status.INSUFFICIENT for f in findings):
        status = Status.INSUFFICIENT
    else:
        status = Status.HEALTHY
    return Investigation(timestamp=snapshot.at, status=status, suspects=tuple(suspects),
                         findings=tuple(findings),
                         evidence_completeness=complete / len(findings) if findings else 0.0)


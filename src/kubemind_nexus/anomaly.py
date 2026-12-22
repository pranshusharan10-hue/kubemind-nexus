"""Sustained deviations from historical robust statistics."""
from collections import defaultdict
from datetime import datetime, timedelta
from enum import StrEnum
from statistics import median
from uuid import UUID

from .models import Contract, Measurement, Metric, Service, Source
from .replay import Snapshot


class Status(StrEnum):
    HEALTHY = "healthy"
    ANOMALY = "suspected_anomaly"
    INSUFFICIENT = "insufficient_evidence"
    MISSING = "missing_telemetry"


class Finding(Contract):
    service: str
    measurement: Measurement
    status: Status
    severity: float = 0.0
    timestamp: datetime
    observation_ids: tuple[UUID, ...] = ()
    explanation: str


# Absolute floors provide stable scores for low-noise and zero-variance baselines.
FLOORS = {
    Measurement.CPU: 0.10,
    Measurement.MEMORY: 15_000_000,
    Measurement.LATENCY: 5.0,
    Measurement.ERROR: 0.015,
}
PROCESS_FLOORS = {
    Measurement.PROCESS_CPU: 0.05,
    Measurement.PROCESS_RSS: 15_000_000,
    Measurement.LATENCY: 5.0,
    Measurement.ERROR: 0.015,
}


def detect(snapshot: Snapshot) -> list[Finding]:
    series: dict[tuple[str, Measurement], list[Metric]] = defaultdict(list)
    services: dict[str, datetime] = {}
    seen = set()
    for item in sorted(snapshot.observations, key=lambda o: (o.observed_at, str(o.observation_id))):
        if item.event_time > snapshot.at or item.observed_at > snapshot.at or item.observation_id in seen:
            continue
        seen.add(item.observation_id)
        if isinstance(item, Service):
            services[item.service] = min(services.get(item.service, item.event_time), item.event_time)
        elif isinstance(item, Metric):
            services[item.service] = min(services.get(item.service, item.event_time), item.event_time)
            series[item.service, item.measurement].append(item)
    cadence = timedelta(seconds=snapshot.run.sampling_interval_seconds)
    findings = []
    floors = PROCESS_FLOORS if snapshot.run.source == Source.LOCAL_KUBERNETES else FLOORS
    for service in sorted(services):
        for measurement, floor in floors.items():
            samples = sorted(series[service, measurement], key=lambda s: s.event_time)
            # A gap in the latest telemetry is itself evidence of a collection problem.
            last_time = samples[-1].event_time if samples else services[service]
            if snapshot.at - last_time > cadence * 2:
                findings.append(Finding(
                    service=service, measurement=measurement, status=Status.MISSING,
                    timestamp=last_time, observation_ids=tuple(s.observation_id for s in samples[-1:]),
                    explanation="No measurement received within two expected sampling intervals.",
                ))
                continue
            recent = samples[-3:]
            history = samples[:-3][-30:][:10]
            if len(history) < 5 or len(recent) < 3 or (
                recent[-1].event_time - recent[0].event_time > cadence * 3
            ):
                findings.append(Finding(
                    service=service, measurement=measurement, status=Status.INSUFFICIENT,
                    timestamp=last_time, explanation="Requires five historical and three recent samples.",
                ))
                continue
            center = median(sample.value for sample in history)
            mad = median(abs(sample.value - center) for sample in history)
            threshold = max(5 * 1.4826 * mad, abs(center) * 0.15, floor)
            deviations = [(sample.value - center) / threshold for sample in recent]
            score = max(0.0, min(deviations))
            sustained_cpu = measurement == Measurement.CPU and all(
                sample.value >= 0.85 for sample in recent
            )
            if sustained_cpu:
                score = max(score, min(sample.value for sample in recent) / 0.85)
            status = Status.ANOMALY if score >= 1 else Status.HEALTHY
            findings.append(Finding(
                service=service, measurement=measurement, status=status,
                severity=round(score, 4) if status == Status.ANOMALY else 0.0,
                timestamp=last_time,
                observation_ids=tuple(sample.observation_id for sample in history + recent),
                explanation=(f"Recent values {min(s.value for s in recent):.4g} to "
                             f"{max(s.value for s in recent):.4g}; historical median {center:.4g}, "
                             f"MAD {mad:.4g}, deviation threshold {threshold:.4g}." +
                             (" Sustained CPU fraction at least 0.85." if sustained_cpu else "")),
            ))
    return findings


from datetime import UTC, datetime, timedelta
from enum import StrEnum
from random import Random
from uuid import UUID, uuid4, uuid5

from pydantic import Field, model_validator

from .evaluation import GroundTruth
from .models import Contract, Measurement, Metric, Run, Service, Source, Span, Telemetry, UNITS

SERVICES = ("gateway", "checkout", "inventory", "payment")
EPOCH = datetime(2025, 1, 1, tzinfo=UTC)


class Scenario(StrEnum):
    HEALTHY = "healthy"
    LATENCY = "inventory-latency"
    CPU = "cpu-saturation"
    MEMORY = "memory-growth"
    MISSING = "missing-telemetry"
    BURST = "traffic-burst"


class SimulationConfig(Contract):
    scenario: Scenario = Scenario.LATENCY
    seed: int = 42
    duration: int = Field(default=600, ge=60, le=86400)
    interval: int = Field(default=10, ge=1, le=60)
    traffic: float = Field(default=100, gt=0, le=10000)
    severity: float = Field(default=0.8, gt=0, le=1)
    incident_at: int | None = Field(default=None, ge=0)

    @model_validator(mode="after")
    def timing(self):
        if self.onset >= self.duration:
            raise ValueError("incident time must precede duration")
        if self.duration // self.interval < 6:
            raise ValueError("simulation requires at least six sample intervals")
        return self

    @property
    def onset(self) -> int:
        return self.incident_at if self.incident_at is not None else self.duration // 2


def generate(
    config: SimulationConfig, run_id: UUID | None = None,
) -> tuple[Run, list[Telemetry], GroundTruth]:
    run_id = run_id or uuid4()
    rng = Random(config.seed)
    run = Run(run_id=run_id, source=Source.SYNTHETIC, created_at=EPOCH,
              sampling_interval_seconds=config.interval)
    observations: list[Telemetry] = []

    def identifier() -> UUID:
        return uuid5(run_id, str(rng.getrandbits(128)))

    def common(service: str, at: datetime) -> dict:
        return dict(observation_id=identifier(), run_id=run_id, event_time=at,
                    observed_at=at, service=service, namespace="shop",
                    source=Source.SYNTHETIC, provenance="synthetic-simulator-v1")

    for service in SERVICES:
        observations.append(Service(**common(service, EPOCH), deployment=service,
                                    version="v1", pod=f"{service}-0"))

    for seconds in range(0, config.duration, config.interval):
        at = EPOCH + timedelta(seconds=seconds)
        active = seconds >= config.onset
        progress = max(0, seconds - config.onset) / max(1, config.duration - config.onset)
        latency = {"inventory": 20.0, "payment": 30.0}
        cpus = {service: 0.35 + rng.uniform(-0.015, 0.015) for service in SERVICES}
        memory = {service: 250_000_000 + rng.uniform(-3e6, 3e6) for service in SERVICES}
        error = {service: 0.005 + rng.uniform(0, 0.002) for service in SERVICES}
        traffic = config.traffic * (1 + rng.uniform(-0.025, 0.025))
        if active and config.scenario == Scenario.LATENCY:
            latency["inventory"] += 400 * config.severity * progress
        if active and config.scenario == Scenario.CPU:
            cpus["payment"] = 0.72 + 0.27 * config.severity
            latency["payment"] += 100 * config.severity
            error["payment"] += 0.1 * config.severity
            error["checkout"] += 0.04 * config.severity
            error["gateway"] += 0.04 * config.severity
        if active and config.scenario == Scenario.MEMORY:
            memory["inventory"] += 500e6 * config.severity * progress
        if config.scenario == Scenario.BURST and config.onset <= seconds < (
            config.onset + 2 * config.interval
        ):
            traffic *= 1.6
            cpus = {service: cpu + 0.08 for service, cpu in cpus.items()}

        # One representative synchronous request per interval; children are nested.
        latency = {service: value + rng.uniform(-1, 1) for service, value in latency.items()}
        latency["checkout"] = latency["inventory"] + latency["payment"] + 10
        latency["gateway"] = latency["checkout"] + 8
        metrics = {}
        for service in SERVICES:
            metrics[service] = {
                Measurement.CPU: cpus[service],
                Measurement.MEMORY: memory[service],
                Measurement.THROUGHPUT: traffic,
                Measurement.LATENCY: latency[service],
                Measurement.ERROR: error[service],
                Measurement.RESTARTS: 0.0,
            }
            if active and config.scenario == Scenario.MISSING and service == "inventory":
                continue
            for measurement, value in metrics[service].items():
                observations.append(Metric(**common(service, at), measurement=measurement,
                                           value=value, unit=UNITS[measurement]))

        trace_id = identifier()
        ids = {service: identifier() for service in SERVICES}
        starts = {"gateway": at, "checkout": at + timedelta(milliseconds=4)}
        starts["inventory"] = starts["checkout"] + timedelta(milliseconds=5)
        starts["payment"] = starts["inventory"] + timedelta(milliseconds=latency["inventory"])
        parents = {"gateway": None, "checkout": "gateway", "inventory": "checkout",
                   "payment": "checkout"}
        failed = rng.random() < error["payment"]
        for service in SERVICES:
            if active and config.scenario == Scenario.MISSING and service == "inventory":
                continue
            start = starts[service]
            end = start + timedelta(milliseconds=latency[service])
            observations.append(Span(
                **common(service, end), trace_id=trace_id, span_id=ids[service],
                parent_span_id=ids[parents[service]] if parents[service] else None,
                operation="request", start_time=start, end_time=end,
                duration_ms=(end - start).total_seconds() * 1000,
                status="error" if failed and service != "inventory" else "ok",
            ))
    root = {Scenario.LATENCY: "inventory", Scenario.CPU: "payment",
            Scenario.MEMORY: "inventory", Scenario.MISSING: "inventory"}.get(config.scenario)
    truth = GroundTruth(run_id=run_id, scenario=config.scenario, root_service=root,
                        incident_start=EPOCH + timedelta(seconds=config.onset) if root else None)
    return run, observations, truth


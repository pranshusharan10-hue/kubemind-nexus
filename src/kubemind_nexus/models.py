from datetime import UTC, datetime
from enum import StrEnum
from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import (
    AwareDatetime, BaseModel, ConfigDict, Field, TypeAdapter, field_validator, model_validator,
)

Nonempty = Annotated[str, Field(min_length=1, max_length=256)]


class Contract(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)


class Source(StrEnum):
    SYNTHETIC = "synthetic"
    KUBERNETES = "kubernetes"
    PROMETHEUS = "prometheus"
    OPENTELEMETRY = "opentelemetry"
    IMPORTED = "imported"


class Observation(Contract):
    observation_id: UUID
    run_id: UUID
    event_time: AwareDatetime
    observed_at: AwareDatetime
    source: Source
    schema_version: Literal[1] = 1
    provenance: Nonempty
    service: Nonempty
    namespace: Nonempty

    @field_validator("event_time", "observed_at", mode="before")
    @classmethod
    def reject_numeric_time(cls, value: object) -> object:
        if not isinstance(value, (datetime, str)):
            raise ValueError("timestamp must be an ISO-8601 string or datetime")
        if isinstance(value, str) and "T" not in value:
            raise ValueError("timestamp must contain date, time and timezone")
        return value

    @field_validator("event_time", "observed_at")
    @classmethod
    def utc(cls, value: datetime) -> datetime:
        return value.astimezone(UTC)

    @model_validator(mode="after")
    def chronological(self) -> Self:
        if self.observed_at < self.event_time:
            raise ValueError("observed_at precedes event_time")
        return self


class Service(Observation):
    kind: Literal["service"] = "service"
    deployment: Nonempty
    pod: Nonempty | None = None
    version: Nonempty


class Measurement(StrEnum):
    CPU = "cpu_utilization"
    MEMORY = "memory_usage"
    THROUGHPUT = "request_throughput"
    LATENCY = "request_latency"
    ERROR = "error_rate"
    RESTARTS = "container_restarts"
    STORAGE = "storage_throughput"
    NETWORK = "network_throughput"


UNITS = {
    Measurement.CPU: "fraction_of_cpu_limit",
    Measurement.MEMORY: "bytes",
    Measurement.THROUGHPUT: "requests_per_second",
    Measurement.LATENCY: "milliseconds",
    Measurement.ERROR: "fraction_of_requests",
    Measurement.RESTARTS: "count",
    Measurement.STORAGE: "bytes_per_second",
    Measurement.NETWORK: "bytes_per_second",
}


class Metric(Observation):
    kind: Literal["metric"] = "metric"
    measurement: Measurement
    value: Annotated[float, Field(ge=0, strict=True)]
    unit: Nonempty

    @model_validator(mode="after")
    def semantics(self) -> Self:
        if self.unit != UNITS[self.measurement]:
            raise ValueError(f"expected unit {UNITS[self.measurement]}")
        if self.measurement in (Measurement.CPU, Measurement.ERROR) and self.value > 1:
            raise ValueError("fraction must be in [0, 1]")
        if self.measurement == Measurement.RESTARTS and not self.value.is_integer():
            raise ValueError("restart count must be integral")
        return self


class Span(Observation):
    kind: Literal["span"] = "span"
    trace_id: UUID
    span_id: UUID
    parent_span_id: UUID | None = None
    operation: Nonempty
    start_time: AwareDatetime
    end_time: AwareDatetime
    duration_ms: Annotated[float, Field(ge=0)]
    status: Literal["ok", "error"]

    @field_validator("start_time", "end_time", mode="before")
    @classmethod
    def span_timestamp(cls, value: object) -> object:
        return Observation.reject_numeric_time(value)

    @field_validator("start_time", "end_time")
    @classmethod
    def span_utc(cls, value: datetime) -> datetime:
        return value.astimezone(UTC)

    @model_validator(mode="after")
    def timing(self) -> Self:
        duration = (self.end_time - self.start_time).total_seconds() * 1000
        if duration < 0 or abs(duration - self.duration_ms) > 0.001:
            raise ValueError("inconsistent span duration")
        if self.event_time != self.end_time or self.parent_span_id == self.span_id:
            raise ValueError("invalid span event time or parent")
        return self


class KubernetesEvent(Observation):
    kind: Literal["event"] = "event"
    resource_kind: Nonempty
    resource_identity: Nonempty
    event_type: Literal["Normal", "Warning"]
    reason: Nonempty
    sanitized_message: Annotated[str, Field(min_length=1, max_length=1024)]

    @field_validator("sanitized_message")
    @classmethod
    def safe_text(cls, value: str) -> str:
        if any(ord(char) < 32 for char in value):
            raise ValueError("event message must be sanitized single-line text")
        return value


class DeploymentChange(Observation):
    kind: Literal["deployment_change"] = "deployment_change"
    previous_revision: Nonempty
    new_revision: Nonempty

    @model_validator(mode="after")
    def changed(self) -> Self:
        if self.previous_revision == self.new_revision:
            raise ValueError("revision must change")
        return self


Telemetry = Annotated[
    Service | Metric | Span | KubernetesEvent | DeploymentChange, Field(discriminator="kind")
]
TELEMETRY = TypeAdapter(Telemetry)


class Run(Contract):
    run_id: UUID
    source: Source
    created_at: AwareDatetime
    sampling_interval_seconds: Annotated[int, Field(gt=0)]
    schema_version: Literal[1] = 1


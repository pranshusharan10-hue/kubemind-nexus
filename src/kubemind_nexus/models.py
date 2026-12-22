from datetime import UTC, datetime
from enum import StrEnum
from math import isfinite
from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import (
    AwareDatetime, BaseModel, ConfigDict, Field, TypeAdapter, field_validator, model_serializer,
    model_validator,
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
    LOCAL_KUBERNETES = "local_kubernetes"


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


class WorkloadState(Contract):
    pod_uid: Nonempty
    container: Nonempty
    container_state: Literal["running", "waiting", "terminated", "unknown"]
    ready: bool
    phase: Nonempty
    restart_count: Annotated[int, Field(ge=0)]
    available_replicas: Annotated[int, Field(ge=0)] | None = None
    desired_replicas: Annotated[int, Field(ge=0)] | None = None
    revision: Nonempty | None = None
    requests: dict[str, str] = Field(default_factory=dict)
    limits: dict[str, str] = Field(default_factory=dict)
    network_service: Nonempty | None = None


class Service(Observation):
    kind: Literal["service"] = "service"
    deployment: Nonempty
    pod: Nonempty | None = None
    version: Nonempty
    workload: WorkloadState | None = None

    @model_serializer(mode="wrap")
    def serialize(self, handler):
        data = handler(self)
        if self.workload is None:
            data.pop("workload", None)
        return data


class Measurement(StrEnum):
    CPU = "cpu_utilization"
    MEMORY = "memory_usage"
    THROUGHPUT = "request_throughput"
    LATENCY = "request_latency"
    ERROR = "error_rate"
    RESTARTS = "container_restarts"
    STORAGE = "storage_throughput"
    NETWORK = "network_throughput"
    PROCESS_CPU = "process_cpu_consumption"
    PROCESS_CPU_TIME = "process_cpu_time"
    PROCESS_RSS = "process_resident_memory"
    REQUEST_COUNT = "request_count"
    LATENCY_P50 = "request_latency_p50"
    LATENCY_P99 = "request_latency_p99"
    IN_FLIGHT = "in_flight_requests"
    DOWNSTREAM_LATENCY = "downstream_latency_p95"
    DOWNSTREAM_ERROR = "downstream_error_rate"
    REQUEST_DURATION_BUCKET = "request_duration_bucket"
    DOWNSTREAM_DURATION_BUCKET = "downstream_duration_bucket"


UNITS = {
    Measurement.CPU: "fraction_of_cpu_limit",
    Measurement.MEMORY: "bytes",
    Measurement.THROUGHPUT: "requests_per_second",
    Measurement.LATENCY: "milliseconds",
    Measurement.ERROR: "fraction_of_requests",
    Measurement.RESTARTS: "count",
    Measurement.STORAGE: "bytes_per_second",
    Measurement.NETWORK: "bytes_per_second",
    Measurement.PROCESS_CPU: "cpu_cores",
    Measurement.PROCESS_CPU_TIME: "cpu_seconds",
    Measurement.PROCESS_RSS: "bytes",
    Measurement.REQUEST_COUNT: "count",
    Measurement.LATENCY_P50: "milliseconds",
    Measurement.LATENCY_P99: "milliseconds",
    Measurement.IN_FLIGHT: "count",
    Measurement.DOWNSTREAM_LATENCY: "milliseconds",
    Measurement.DOWNSTREAM_ERROR: "fraction_of_requests",
    Measurement.REQUEST_DURATION_BUCKET: "count",
    Measurement.DOWNSTREAM_DURATION_BUCKET: "count",
}


class Metric(Observation):
    kind: Literal["metric"] = "metric"
    measurement: Measurement
    value: Annotated[float, Field(ge=0, strict=True)]
    unit: Nonempty
    histogram_upper_seconds: Nonempty | None = None

    @model_serializer(mode="wrap")
    def serialize(self, handler):
        data = handler(self)
        if self.histogram_upper_seconds is None:
            data.pop("histogram_upper_seconds", None)
        return data

    @model_validator(mode="after")
    def semantics(self) -> Self:
        if self.unit != UNITS[self.measurement]:
            raise ValueError(f"expected unit {UNITS[self.measurement]}")
        if self.measurement in (
            Measurement.CPU, Measurement.ERROR, Measurement.DOWNSTREAM_ERROR,
        ) and self.value > 1:
            raise ValueError("fraction must be in [0, 1]")
        if self.measurement == Measurement.RESTARTS and not self.value.is_integer():
            raise ValueError("restart count must be integral")
        if self.measurement in (
            Measurement.REQUEST_DURATION_BUCKET, Measurement.DOWNSTREAM_DURATION_BUCKET,
        ):
            boundary = self.histogram_upper_seconds
            if boundary is None or not self.value.is_integer():
                raise ValueError("histogram requires a boundary and integer count")
            if boundary != "+Inf" and (not isfinite(float(boundary)) or float(boundary) < 0):
                raise ValueError("invalid histogram boundary")
        elif self.histogram_upper_seconds is not None:
            raise ValueError("histogram boundary only applies to histogram measurements")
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
    span_kind: Literal["server", "client", "internal", "producer", "consumer", "unspecified"] | None = None
    http_status: Annotated[int, Field(ge=100, le=599)] | None = None
    peer_service: Nonempty | None = None

    @model_serializer(mode="wrap")
    def serialize(self, handler):
        data = handler(self)
        for field in ("span_kind", "http_status", "peer_service"):
            if data.get(field) is None:
                data.pop(field, None)
        return data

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


class StreamQuality(Contract):
    observations: Annotated[int, Field(ge=0)]
    services: tuple[str, ...] = ()
    successful_polls: Annotated[int, Field(ge=0)]
    failed_polls: Annotated[int, Field(ge=0)]
    issues: tuple[str, ...] = ()


class RecordingQuality(Contract):
    started_at: AwareDatetime
    ended_at: AwareDatetime
    status: Literal["complete", "partial", "interrupted"]
    streams: dict[str, StreamQuality]
    trace_count: Annotated[int, Field(ge=0)]
    relationships: tuple[str, ...] = ()

    @model_validator(mode="after")
    def timing(self) -> Self:
        if self.ended_at < self.started_at:
            raise ValueError("recording end precedes start")
        return self


class Run(Contract):
    run_id: UUID
    source: Source
    created_at: AwareDatetime
    sampling_interval_seconds: Annotated[int, Field(gt=0)]
    schema_version: Literal[1] = 1
    recording: RecordingQuality | None = None

    @model_serializer(mode="wrap")
    def serialize(self, handler):
        data = handler(self)
        if self.recording is None:
            data.pop("recording", None)
        return data


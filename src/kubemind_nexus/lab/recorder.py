"""Poll real telemetry sources without giving investigation access to capture metadata."""

import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from threading import Event
from uuid import UUID, uuid4

from ..ingestion import ingest
from ..models import (
    Measurement, Metric, RecordingQuality, Run, Service, Source, Span, StreamQuality, Telemetry,
)
from ..storage import Store
from .infrastructure import SERVICES, LabError
from .tracing import relationships

Poll = Callable[[UUID, datetime], tuple[list[Telemetry], list[str]]]
SOURCES = (Source.PROMETHEUS, Source.OPENTELEMETRY, Source.KUBERNETES)
REQUIRED_METRICS = {Measurement.PROCESS_CPU, Measurement.PROCESS_RSS, Measurement.LATENCY,
                    Measurement.ERROR, Measurement.THROUGHPUT}


def retry(poll: Poll, run_id: UUID, started: datetime) -> tuple[list[Telemetry], list[str], bool]:
    for attempt in range(2):
        try:
            items, issues = poll(run_id, started)
            return items, issues, True
        except (LabError, ValueError, KeyError, TypeError, AttributeError, OSError, OverflowError):
            if attempt == 0:
                time.sleep(.25)
    return [], ["Source unavailable after bounded retry"], False


def record(store: Store, polls: dict[Source, Poll], duration: int, interval: int,
           stop: Event | None = None, *, drain_seconds: int = 5,
           run_id: UUID | None = None, started_event: Event | None = None,
           finish: Event | None = None) -> Run:
    if not 1 <= duration <= 600 or not 1 <= interval <= 60:
        raise ValueError("Capture duration must be 1–600 seconds and interval 1–60 seconds")
    stop = stop or Event()
    started = datetime.now(UTC)
    deadline = time.monotonic() + duration
    run_id = run_id or uuid4()
    if started_event:
        started_event.set()
    observations: dict[UUID, Telemetry] = {}
    success = dict.fromkeys(SOURCES, 0)
    failure = dict.fromkeys(SOURCES, 0)
    issues: dict[Source, set[str]] = {source: set() for source in SOURCES}
    interrupted = False

    def gather(source: Source, items: list[Telemetry], notes: list[str], ok: bool):
        success[source] += int(ok)
        failure[source] += int(not ok)
        issues[source].update(notes)
        for item in items:
            if item.source != source or item.run_id != run_id:
                issues[source].add("Observation has unexpected source or run ID")
                continue
            previous = observations.get(item.observation_id)
            if previous is not None:
                if previous != item.model_copy(update={"observed_at": previous.observed_at}):
                    issues[source].add("Conflicting duplicate observation")
                continue
            observations[item.observation_id] = item

    with ThreadPoolExecutor(max_workers=3) as executor:
        try:
            while True:
                if stop.is_set():
                    interrupted = True
                    break
                tick = time.monotonic()
                jobs = {source: executor.submit(retry, polls[source], run_id, started)
                        for source in SOURCES if source in polls}
                for source in SOURCES:
                    if source in jobs:
                        gather(source, *jobs[source].result())
                    else:
                        gather(source, [], ["Source not configured"], False)
                remaining = deadline-time.monotonic()
                if remaining <= 0 or (finish and finish.is_set()):
                    break
                if stop.wait(min(remaining, max(0, interval-(time.monotonic()-tick)))):
                    interrupted = True
                    break
            # Allow the bounded SDK/Collector batch windows to flush.
            if not interrupted and Source.OPENTELEMETRY in polls and drain_seconds:
                if stop.wait(drain_seconds):
                    interrupted = True
                else:
                    gather(Source.OPENTELEMETRY, *retry(polls[Source.OPENTELEMETRY], run_id, started))
        except KeyboardInterrupt:
            interrupted = True
            stop.set()
    ended = datetime.now(UTC)
    streams = {}
    all_items = list(observations.values())
    spans = [item for item in all_items if isinstance(item, Span)]
    edges, full_traces = relationships(spans)
    trace_count = len({span.trace_id for span in spans})
    meta_services = {item.service for item in all_items if isinstance(item, Service)}
    metric_coverage = {(item.service, item.measurement) for item in all_items
                       if isinstance(item, Metric) and item.source == Source.PROMETHEUS}
    if not all((service, metric) in metric_coverage for service in SERVICES for metric in REQUIRED_METRICS):
        issues[Source.PROMETHEUS].add("Required metric coverage incomplete")
    if not full_traces:
        issues[Source.OPENTELEMETRY].add("No complete multi-service trace observed")
    if meta_services != set(SERVICES):
        issues[Source.KUBERNETES].add("Required workload metadata incomplete")
    for source in SOURCES:
        selected = [item for item in all_items if item.source == source]
        streams[source.value] = StreamQuality(
            observations=len(selected), services=tuple(sorted({item.service for item in selected})),
            successful_polls=success[source], failed_polls=failure[source],
            issues=tuple(sorted(issues[source])),
        )
    # Expired or absent events are documented but do not invalidate workload metadata.
    actionable = set().union(*issues.values()) - {"No Kubernetes events currently retained"}
    status = "interrupted" if interrupted else "partial" if actionable or any(failure.values()) else "complete"
    run = Run(run_id=run_id, source=Source.LOCAL_KUBERNETES, created_at=started,
              sampling_interval_seconds=interval, recording=RecordingQuality(
                  started_at=started, ended_at=ended, status=status, streams=streams,
                  trace_count=trace_count, relationships=tuple(sorted(edges)),
              ))
    ingest(store, run, all_items)
    return run


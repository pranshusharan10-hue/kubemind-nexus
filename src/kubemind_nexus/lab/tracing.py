"""Normalize OTLP JSON spans and reconstruct observed cross-service edges."""

import base64
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid5

from ..models import Source, Span
from .http import get_json
from .infrastructure import NAMESPACE, SERVICES

SPAN_KINDS = {0: "unspecified", 1: "internal", 2: "server", 3: "client",
              4: "producer", 5: "consumer"}
EXPECTED = {"gateway->checkout", "checkout->inventory", "checkout->payment"}


def nanoseconds(value: object) -> datetime:
    ns = int(value)
    if ns <= 0:
        raise ValueError("Invalid nanosecond timestamp")
    seconds, remainder = divmod(ns, 1_000_000_000)
    return datetime.fromtimestamp(seconds, UTC) + timedelta(microseconds=remainder // 1000)


def otlp_id(value: str, size: int) -> UUID:
    if len(value) == size * 2:
        raw = bytes.fromhex(value)
    else:
        raw = base64.b64decode(value, validate=True)
    if len(raw) != size or not any(raw):
        raise ValueError("Invalid OTLP identifier")
    return UUID(int=int.from_bytes(raw, "big"))


def convert(record: dict, run_id: UUID, observed_at: datetime) -> Span:
    span = record["span"]
    service = record["service"]
    if service not in SERVICES:
        raise ValueError("Unknown trace service")
    trace_id = otlp_id(span["traceId"], 16)
    span_id = otlp_id(span["spanId"], 8)
    parent = otlp_id(span["parentSpanId"], 8) if span.get("parentSpanId") else None
    start = nanoseconds(span["startTimeUnixNano"])
    end = nanoseconds(span["endTimeUnixNano"])
    if end > observed_at:
        raise ValueError("Span ends ahead of recorder clock")
    if record.get("received_at"):
        received = datetime.fromisoformat(record["received_at"])
        if received.tzinfo is None or received < end or received > observed_at:
            raise ValueError("Trace collector clock inconsistent with span/recorder")
    kind = span.get("kind", 0)
    if isinstance(kind, str) and kind.startswith("SPAN_KIND_"):
        kind = kind.removeprefix("SPAN_KIND_").lower()
    else:
        kind = SPAN_KINDS[int(kind)]
    attributes = {a["key"]: a["value"] for a in span.get("attributes", [])}
    status = attributes.get("http.response.status_code", {}).get("intValue")
    peer = attributes.get("peer.service", {}).get("stringValue")
    peer = peer if peer in SERVICES else None
    # Names from our instrumentation are fixed; never retain arbitrary span names.
    path = {"gateway": "/checkout", "checkout": "/checkout",
            "inventory": "/reserve", "payment": "/authorize"}
    operation = f"POST {peer}{path[peer]}" if kind == "client" and peer else f"POST {path[service]}"
    return Span(
        observation_id=uuid5(run_id, f"otlp:{trace_id}:{span_id}"), run_id=run_id,
        source=Source.OPENTELEMETRY, provenance="otlp-http-collector-v1", namespace=NAMESPACE,
        service=service, event_time=end, observed_at=observed_at, trace_id=trace_id,
        span_id=span_id, parent_span_id=parent, start_time=start, end_time=end,
        duration_ms=(end-start).total_seconds()*1000, operation=operation,
        status="error" if str(span.get("status", {}).get("code", 0)) in ("2", "STATUS_CODE_ERROR")
        else "ok", span_kind=kind, http_status=int(status) if status is not None else None,
        peer_service=peer,
    )


class TraceReader:
    def __init__(self, base: str):
        self.base = base
        self.generation = None
        self.cursor = 0

    def begin(self) -> None:
        page = get_json(self.base, "/spans", {"limit": 1})
        self.generation = page["generation"]
        self.cursor = page["head"]

    def collect(self, run_id: UUID, started: datetime) -> tuple[list[Span], list[str]]:
        if self.generation is None:
            self.begin()
        result = []
        issues = []
        cursor, generation = self.cursor, self.generation
        for _ in range(25):
            page = get_json(self.base, "/spans", {"cursor": cursor})
            if page["generation"] != generation:
                issues.append("Trace receiver restarted; buffered history may be lost")
                generation = page["generation"]
                cursor = 0
                continue
            if page["first"] > cursor + 1:
                issues.append("Trace receiver buffer overflow")
            for record in page["records"]:
                cursor = record["sequence"]
                try:
                    span = convert(record, run_id, datetime.now(UTC))
                    if span.start_time >= started:
                        result.append(span)
                except (ValueError, KeyError, TypeError, OverflowError):
                    issues.append("Malformed span or inconsistent source clock")
            if cursor >= page["head"]:
                self.cursor, self.generation = cursor, generation
                return result, issues
        self.cursor, self.generation = cursor, generation
        issues.append("Trace receiver page limit reached")
        return result, issues


def relationships(spans: list[Span]) -> tuple[set[str], int]:
    traces: dict[UUID, dict[UUID, Span]] = defaultdict(dict)
    for span in spans:
        traces[span.trace_id][span.span_id] = span
    all_edges = set()
    complete = 0
    for group in traces.values():
        edges = set()
        for span in group.values():
            parent = group.get(span.parent_span_id)
            if parent and parent.service != span.service:
                edges.add(f"{parent.service}->{span.service}")
        all_edges.update(edges)
        if EXPECTED <= edges:
            complete += 1
    return all_edges, complete


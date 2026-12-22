"""Explicit trace lineage and caller-to-callee topology."""
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta
from statistics import median
from uuid import UUID

from ..models import Contract, Span
from ..replay import Snapshot
from .window import AnalysisConfig, recent_seconds, visible


class Node(Contract):
    service: str
    observed: bool
    server_requests: int
    latest_observation: datetime | None


class Edge(Contract):
    caller: str
    callee: str
    requests: int
    trace_count: int
    errors: int
    error_rate: float
    median_latency_ms: float
    latency_deviation: float | None
    paired_requests: int
    evidence_quality: float
    latest_observation: datetime
    observation_ids: tuple[UUID, ...]


class ServiceGraph(Contract):
    schema_version: int = 1
    timestamp: datetime
    nodes: tuple[Node, ...]
    edges: tuple[Edge, ...]
    trace_count: int
    span_count: int
    complete_traces: int
    missing_parents: int
    duplicate_spans: int
    conflicting_spans: int
    call_direction: str = "caller_to_callee"
    symptom_direction: str = "callee_to_caller"


@dataclass(frozen=True)
class Call:
    caller: str
    callee: str
    trace_id: UUID
    at: datetime
    duration: float
    error: bool
    paired: bool
    ids: tuple[UUID, ...]


@dataclass(frozen=True)
class Request:
    span: Span
    exclusive_ms: float | None
    waiting_fraction: float | None
    local_error: bool | None
    downstream_error: bool | None
    supporting_ids: tuple[UUID, ...]
    uncertain: bool


@dataclass(frozen=True)
class TraceEvidence:
    graph: ServiceGraph
    requests: tuple[Request, ...]
    calls: tuple[Call, ...]


def errored(span: Span) -> bool:
    return span.status == "error" or (span.http_status or 200) >= 400


def gap_score(current, baseline, floor):
    if not current or not baseline:
        return None
    center = median(baseline)
    mad = median(abs(x-center) for x in baseline)
    return max(0., (median(current)-center)/max(5*1.4826*mad, center*.15, floor))


def exclusive_time(parent: Span, children: list[Span]) -> float | None:
    """Subtract the union of contained outgoing-call intervals, once."""
    if any(c.start_time < parent.start_time or c.end_time > parent.end_time for c in children):
        return None
    intervals = sorted((c.start_time, c.end_time) for c in children)
    total = 0.
    end = parent.start_time
    for left, right in intervals:
        if right > end:
            total += (right-max(left, end)).total_seconds()*1000
            end = right
    return max(0., parent.duration_ms-total)


def outgoing(parent: Span, children: dict[UUID, list[Span]]) -> list[Span]:
    """Find immediate outbound calls through internal local instrumentation."""
    result = []
    pending = list(children.get(parent.span_id, []))
    seen = {parent.span_id}
    while pending:
        child = pending.pop()
        if child.span_id in seen:
            continue
        seen.add(child.span_id)
        if child.span_kind == "client" or child.service != parent.service:
            result.append(child)
        else:
            pending.extend(children.get(child.span_id, []))
    return result


def reconstruct(snapshot: Snapshot, config: AnalysisConfig = AnalysisConfig()) -> TraceEvidence:
    snapshot = visible(snapshot, config)
    nodes = {}
    groups: dict[UUID, dict[UUID, Span]] = defaultdict(dict)
    conflicting_traces = set()
    duplicates = conflicts = missing = complete = 0
    for item in snapshot.observations:
        nodes[item.service] = max(nodes.get(item.service, item.event_time), item.event_time)
        if isinstance(item, Span):
            previous = groups[item.trace_id].get(item.span_id)
            if previous:
                duplicates += 1
                if previous.model_copy(update={"observation_id": item.observation_id,
                                                "observed_at": item.observed_at}) != item:
                    conflicts += 1
                    conflicting_traces.add(item.trace_id)
                if (item.observed_at, str(item.observation_id)) >= (
                    previous.observed_at, str(previous.observation_id)
                ):
                    continue
            groups[item.trace_id][item.span_id] = item

    calls, requests = [], []
    requested: dict[str, int] = defaultdict(int)
    for trace_id, group in groups.items():
        children: dict[UUID, list[Span]] = defaultdict(list)
        missing_here = 0
        for span in group.values():
            if span.parent_span_id is not None:
                if span.parent_span_id in group:
                    children[span.parent_span_id].append(span)
                else:
                    missing_here += 1
        missing += missing_here
        matched_clients = set()
        for span in group.values():
            if span.span_kind not in ("server", None, "unspecified"):
                continue
            parent = group.get(span.parent_span_id)
            if parent is not None and parent.service != span.service:
                paired = parent.span_kind == "client"
                if paired:
                    matched_clients.add(parent.span_id)
                calls.append(Call(parent.service, span.service, trace_id, max(parent.end_time, span.end_time),
                                  parent.duration_ms if paired else span.duration_ms,
                                  errored(span) or (paired and errored(parent)), True,
                                  (parent.observation_id, span.observation_id)))
        unmatched = 0
        for span in group.values():
            if span.span_kind == "client" and span.span_id not in matched_clients:
                unmatched += 1
                if span.peer_service and span.peer_service != span.service:
                    calls.append(Call(span.service, span.peer_service, trace_id, span.end_time,
                                      span.duration_ms, errored(span), False, (span.observation_id,)))
        # A retained single root with no missing links is a structurally complete trace.
        roots = [s.span_id for s in group.values() if s.parent_span_id is None]
        reached, pending = set(), list(roots)
        while pending:
            span_id = pending.pop()
            if span_id in reached:
                continue
            reached.add(span_id)
            pending.extend(c.span_id for c in children[span_id])
        connected = len(roots) == 1 and len(reached) == len(group) and not missing_here
        if connected and not unmatched and trace_id not in conflicting_traces:
            complete += 1
        for span in group.values():
            if span.span_kind not in ("server", None, "unspecified"):
                continue
            requested[span.service] += 1
            local_children = outgoing(span, children)
            # Missing ancestry or dangling children cannot establish exact local time.
            uncertain = not connected or trace_id in conflicting_traces
            exclusive = None if uncertain else exclusive_time(span, local_children)
            downstream_error = any(errored(c) or (
                c.span_kind == "client" and any(errored(peer) for peer in children[c.span_id]
                                                if peer.service != c.service)
            ) for c in local_children)
            origin = errored(span) and not downstream_error if not uncertain else (
                False if downstream_error else None)
            waiting = (max(0., 1-exclusive/span.duration_ms)
                       if exclusive is not None and span.duration_ms > 0 else None)
            requests.append(Request(span, exclusive, waiting, origin,
                                    downstream_error if local_children or not uncertain else None,
                                    (span.observation_id, *(c.observation_id for c in local_children)),
                                    uncertain or exclusive is None))
    # Expire call-only nodes/edges; observed services stay candidates within the lookback.
    cutoff = snapshot.at-timedelta(seconds=config.graph_seconds)
    recent = snapshot.at-timedelta(seconds=recent_seconds(config, snapshot.run.sampling_interval_seconds))
    histories = defaultdict(list)
    for call in calls:
        histories[call.caller, call.callee].append(call)
    edges = []
    for (caller, callee), history in sorted(histories.items()):
        active = [c for c in history if c.at >= cutoff]
        if not active:
            continue
        newer = [c for c in history if c.at >= recent]
        older = [c for c in history if c.at < recent]
        paired = sum(c.paired for c in active)
        errors = sum(c.error for c in active)
        latency = gap_score([c.duration for c in newer], [c.duration for c in older], 5.) if (
            len(newer) >= config.sustained_samples and len(older) >= config.minimum_history
        ) else None
        ids = tuple(dict.fromkeys(i for c in sorted(active, key=lambda c: c.at, reverse=True)[:4]
                                  for i in c.ids))
        edges.append(Edge(caller=caller, callee=callee, requests=len(active),
                          trace_count=len({c.trace_id for c in active}), errors=errors,
                          error_rate=errors/len(active), median_latency_ms=median(c.duration for c in active),
                          latency_deviation=latency, paired_requests=paired,
                          evidence_quality=(paired+.5*(len(active)-paired))/len(active),
                          latest_observation=max(c.at for c in active), observation_ids=ids))
    names = set(nodes) | {n for edge in edges for n in (edge.caller, edge.callee)}
    graph = ServiceGraph(timestamp=snapshot.at,
                         nodes=tuple(Node(service=n, observed=n in nodes, server_requests=requested[n],
                                          latest_observation=nodes.get(n)) for n in sorted(names)),
                         edges=tuple(edges), trace_count=len(groups),
                         span_count=sum(len(g) for g in groups.values()), complete_traces=complete,
                         missing_parents=missing, duplicate_spans=duplicates, conflicting_spans=conflicts)
    return TraceEvidence(graph, tuple(requests), tuple(calls))


def propagation_paths(graph: ServiceGraph, service: str, affected: set[str] | None = None):
    """Shortest observed reverse-call paths with cycle-safe traversal."""
    parents = defaultdict(set)
    for edge in graph.edges:
        parents[edge.callee].add(edge.caller)
    reached = {service}
    queue = [(service,)]
    paths = []
    for path in queue:
        for caller in sorted(parents[path[-1]]):
            if caller in reached:
                continue
            reached.add(caller)
            next_path = (*path, caller)
            queue.append(next_path)
            if affected is None or caller in affected:
                paths.append(next_path)
    return tuple(paths)


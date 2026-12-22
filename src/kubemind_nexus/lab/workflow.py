"""Own all temporary forwards and the lifetime of bounded capture/traffic sessions."""
from collections import Counter
from contextlib import ExitStack, contextmanager
from concurrent.futures import ThreadPoolExecutor
from threading import Event
import subprocess

from ..investigation import investigate
from ..models import Source, Span
from ..replay import Replay
from ..storage import Store
from . import kubernetes, prometheus, traffic
from .http import get_json
from .infrastructure import SERVICES, Lab, LabError
from .recorder import record
from .tracing import TraceReader, relationships


@contextmanager
def sources(lab: Lab):
    lab.verify()
    with ExitStack() as stack:
        polls = {}
        try:
            base = stack.enter_context(lab.forward("prometheus", 9090))
            polls[Source.PROMETHEUS] = lambda run, start: prometheus.collect(base, run)
        except (LabError, OSError):
            pass
        try:
            trace_base = stack.enter_context(lab.forward("trace-store", 8080))
            reader = TraceReader(trace_base)
            reader.begin()
            polls[Source.OPENTELEMETRY] = reader.collect
        except (LabError, OSError):
            pass
        try:
            args = stack.enter_context(lab.reader())
            polls[Source.KUBERNETES] = lambda run, start: kubernetes.collect(args, run)
        except (LabError, OSError):
            pass
        yield polls


def status(lab: Lab) -> dict:
    report = lab.status()
    health = {}
    for service, port, path in (("gateway", 8080, "/ready"), ("collector", 13133, "/"),
                                ("trace-store", 8080, "/ready"), ("prometheus", 9090,
                                "/api/v1/targets")):
        try:
            with lab.forward(service, port) as base:
                if service == "prometheus":
                    health["scrapes"] = prometheus.scrape_health(base)
                    health[service] = all(health["scrapes"].values())
                else:
                    get_json(base, path)
                    health[service] = True
        except (LabError, OSError):
            health[service] = False
    try:
        with lab.reader() as args:
            from .infrastructure import command
            access = command([*args, "auth", "can-i", "list", "pods"])
            health["kubernetes_reader"] = access.strip() == "yes"
            denied = {}
            for verb, resource in (("get", "secrets"), ("create", "pods/exec"),
                                   ("delete", "pods"), ("list", "nodes")):
                result = subprocess.run([*args, "auth", "can-i", verb, resource],
                                        capture_output=True, text=True, timeout=20)
                denied[f"{verb} {resource}"] = (
                    result.returncode == 1 and result.stdout.strip() == "no"
                )
            health["reader_denied"] = denied
            health["kubernetes_reader"] = health["kubernetes_reader"] and all(denied.values())
    except (LabError, OSError, subprocess.TimeoutExpired):
        health["kubernetes_reader"] = False
    report["sources"] = health
    report["ready"] = all(
        name in report["workloads"] and report["workloads"][name]["ready"] >= 1
        for name in (*SERVICES, "collector", "trace-store", "prometheus")
    ) and all(health.get(name) is True for name in ("gateway", "collector", "trace-store",
                                                    "prometheus", "kubernetes_reader"))
    return report


def capture(lab: Lab, store: Store, duration: int, interval: int):
    with sources(lab) as polls:
        return record(store, polls, duration, interval)


def run_traffic(lab: Lab, config: traffic.TrafficConfig) -> dict:
    with lab.forward("gateway", 8080) as base:
        return traffic.generate(base, config)


def demo(lab: Lab, store: Store, duration: int, interval: int,
         config: traffic.TrafficConfig) -> dict:
    readiness = status(lab)
    if not readiness["ready"]:
        raise LabError("Lab is not ready; inspect lab status")
    stop = Event()
    with lab.forward("gateway", 8080) as gateway:
        warmup = traffic.generate(gateway, config.model_copy(update={
            "duration": 15, "max_requests": min(config.max_requests, 1000),
        }))
        with sources(lab) as polls, ThreadPoolExecutor(max_workers=1) as executor:
            work = executor.submit(traffic.generate, gateway, config.model_copy(update={
                "duration": duration,
            }), stop)
            try:
                run = record(store, polls, duration, interval, stop=stop)
            finally:
                stop.set()
            stats = work.result()
    # Reopen the same Phase 1 store and replay at two historical timestamps.
    reopened = Store(store.root)
    saved = reopened.run(run.run_id)
    observations = reopened.query(run.run_id)
    counts = Counter(item.kind for item in observations)
    spans = [item for item in observations if isinstance(item, Span)]
    edges, complete_traces = relationships(spans)
    start = saved.recording.started_at
    end = saved.recording.ended_at
    midpoint = start + (end-start)/2
    first = Replay(reopened, saved.run_id, midpoint).snapshot()
    last = Replay(reopened, saved.run_id, end).snapshot()
    diagnosis = investigate(last)
    return {"run": saved, "warmup": warmup, "traffic": stats, "counts": dict(counts),
            "complete_traces": complete_traces, "relationships": sorted(edges),
            "replay": [{"at": first.at, "observations": len(first.observations),
                        "status": investigate(first).status},
                       {"at": last.at, "observations": len(last.observations),
                        "status": diagnosis.status}],
            "investigation": {"status": diagnosis.status,
                              "evidence_completeness": diagnosis.evidence_completeness,
                              "suspects": [s.service for s in diagnosis.suspects]}}


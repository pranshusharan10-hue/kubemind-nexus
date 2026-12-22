"""Small instrumented e-commerce roles and bounded OTLP JSON receiver."""

import asyncio
import json
import logging
import os
import time
from collections import deque
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from threading import Lock
from uuid import uuid4

import httpx
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.propagate import extract, inject
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import SpanKind, Status, StatusCode
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from pydantic import BaseModel, ConfigDict, Field
from faults import FaultState, TARGETS, revision_delay, start_control

ROLE = os.environ.get("SERVICE_ROLE", "gateway")
VERSION = "0.2.0"
SERVICES = ("gateway", "checkout", "inventory", "payment")
PATHS = {"gateway": "/checkout", "checkout": "/checkout",
         "inventory": "/reserve", "payment": "/authorize"}
BUCKETS = (.001, .003, .005, .01, .025, .05, .1, .25, .5, 1, 2, 5)
REQUESTS = Counter("shop_requests", "Completed business HTTP requests", ["outcome"])
LATENCY = Histogram("shop_request_duration_seconds", "Business HTTP duration", buckets=BUCKETS)
DOWNSTREAM = Histogram("shop_downstream_duration_seconds", "Outbound HTTP duration",
                       ["peer"], buckets=BUCKETS)
DOWNSTREAM_REQUESTS = Counter("shop_downstream_requests", "Outbound requests", ["peer", "outcome"])
IN_FLIGHT = Gauge("shop_in_flight_requests", "In-flight business requests")
for outcome in ("success", "error"):
    REQUESTS.labels(outcome)
for peer in ("checkout", "inventory", "payment"):
    DOWNSTREAM.labels(peer)
    for outcome in ("success", "error"):
        DOWNSTREAM_REQUESTS.labels(peer, outcome)

logging.basicConfig(level=logging.INFO, format="%(message)s")
logger = logging.getLogger("shop")
provider = None
if ROLE in SERVICES:
    provider = TracerProvider(resource=Resource.create({
        "service.name": ROLE, "service.version": VERSION,
        "k8s.namespace.name": "kubemind-lab",
        "k8s.pod.name": os.getenv("POD_NAME", ROLE),
    }))
    provider.add_span_processor(BatchSpanProcessor(
        OTLPSpanExporter(endpoint="http://collector:4318/v1/traces", timeout=3),
        max_queue_size=4096, max_export_batch_size=256, schedule_delay_millis=500,
        export_timeout_millis=4000,
    ))
    trace.set_tracer_provider(provider)
tracer = trace.get_tracer("kubemind-nexus.shop")
fault_state = FaultState()


@asynccontextmanager
async def lifespan(app: FastAPI):
    close_control = start_control(fault_state) if ROLE in TARGETS else None
    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(2.0), limits=httpx.Limits(
            max_connections=32, max_keepalive_connections=16,
        ), trust_env=False) as client:
            app.state.client = client
            yield
    finally:
        if close_control:
            close_control()
    if provider:
        provider.force_flush(timeout_millis=5000)
        provider.shutdown()


app = FastAPI(title=f"KubeMind Nexus {ROLE}", lifespan=lifespan)


class Order(BaseModel):
    model_config = ConfigDict(extra="forbid")
    product: int = Field(ge=1, le=5)
    quantity: int = Field(ge=1, le=5)


@app.get("/health")
@app.get("/ready")
async def health():
    return {"status": "ok", "service": ROLE, "version": VERSION}


@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.middleware("http")
async def instrument(request: Request, call_next):
    if request.url.path != PATHS.get(ROLE):
        return await call_next(request)
    started = time.monotonic()
    code = 500
    with IN_FLIGHT.track_inprogress(), tracer.start_as_current_span(
        f"POST {PATHS[ROLE]}", context=extract(request.headers), kind=SpanKind.SERVER,
        attributes={"http.request.method": "POST", "http.route": PATHS[ROLE]},
    ) as span:
        try:
            delay = revision_delay() if ROLE in TARGETS else 0
            if delay:
                await asyncio.sleep(delay)
            response = (JSONResponse({"detail": "Service unavailable"}, status_code=503)
                        if ROLE in TARGETS and await fault_state.apply()
                        else await call_next(request))
            code = response.status_code
            return response
        finally:
            duration = time.monotonic() - started
            span.set_attribute("http.response.status_code", code)
            if code >= 400:
                span.set_status(Status(StatusCode.ERROR))
            REQUESTS.labels("error" if code >= 400 else "success").inc()
            LATENCY.observe(duration)
            logger.info(json.dumps({"timestamp": datetime.now(UTC).isoformat(), "service": ROLE,
                                    "operation": PATHS[ROLE], "status": code,
                                    "duration_ms": round(duration * 1000, 3)}))


async def downstream(peer: str, order: Order):
    started = time.monotonic()
    outcome = "error"
    with tracer.start_as_current_span(
        f"POST {peer}{PATHS[peer]}", kind=SpanKind.CLIENT,
        attributes={"http.request.method": "POST", "server.address": peer, "peer.service": peer},
    ) as span:
        headers = {}
        inject(headers)
        try:
            response = await app.state.client.post(
                f"http://{peer}:8080{PATHS[peer]}", json=order.model_dump(), headers=headers,
            )
            span.set_attribute("http.response.status_code", response.status_code)
            if response.is_success:
                outcome = "success"
                return response.json()
            span.set_status(Status(StatusCode.ERROR))
            raise HTTPException(502, f"{peer} rejected request")
        except httpx.HTTPError as exc:
            span.set_status(Status(StatusCode.ERROR))
            raise HTTPException(503, f"{peer} unavailable") from exc
        finally:
            DOWNSTREAM.labels(peer).observe(time.monotonic() - started)
            DOWNSTREAM_REQUESTS.labels(peer, outcome).inc()


@app.post("/checkout")
async def checkout(order: Order):
    if ROLE == "gateway":
        return await downstream("checkout", order)
    if ROLE != "checkout":
        raise HTTPException(404)
    inventory = await downstream("inventory", order)
    payment = await downstream("payment", order)
    return {"accepted": True, "inventory": inventory, "payment": payment}


@app.post("/reserve")
async def inventory(order: Order):
    if ROLE != "inventory":
        raise HTTPException(404)
    available = 10 + order.product
    if order.quantity > available:
        raise HTTPException(409, "Insufficient stock")
    return {"product": order.product, "reserved": order.quantity, "remaining": available-order.quantity}


@app.post("/authorize")
async def payment(order: Order):
    if ROLE != "payment":
        raise HTTPException(404)
    return {"authorized": True, "fictional_amount": order.product * order.quantity * 100}


# Collector sends OTLP/HTTP JSON. The bounded, cursor-based in-memory receiver
# stores only its own workload spans and never request payloads or headers.
BUFFER_LIMIT = 20000
buffer = deque(maxlen=BUFFER_LIMIT)
buffer_lock = Lock()
generation = str(uuid4())
sequence = 0
SAFE_ATTRIBUTES = {"http.response.status_code", "http.request.method", "http.route",
                   "peer.service", "server.address"}


@app.post("/v1/traces")
async def receive_traces(request: Request):
    global sequence
    if ROLE != "trace-store":
        raise HTTPException(404)
    body = bytearray()
    async for chunk in request.stream():
        body.extend(chunk)
        if len(body) > 4 * 1024 * 1024:
            raise HTTPException(413)
    try:
        payload = json.loads(body)
        records = []
        for resource in payload.get("resourceSpans", []):
            attrs = {a["key"]: a["value"].get("stringValue")
                     for a in resource["resource"].get("attributes", [])}
            service = attrs.get("service.name")
            if service not in SERVICES:
                continue
            for scope in resource.get("scopeSpans", []):
                for span in scope.get("spans", []):
                    # Allowlist attributes and omit events, links, status descriptions.
                    clean = {key: span[key] for key in (
                        "traceId", "spanId", "parentSpanId", "name", "kind",
                        "startTimeUnixNano", "endTimeUnixNano",
                    ) if key in span}
                    clean["status"] = {"code": span.get("status", {}).get("code", 0)}
                    clean["attributes"] = [
                        attr for attr in span.get("attributes", [])
                        if attr["key"] in SAFE_ATTRIBUTES
                    ]
                    records.append((service, clean))
        if len(records) > BUFFER_LIMIT:
            raise HTTPException(413)
    except (ValueError, KeyError, TypeError) as exc:
        raise HTTPException(400, "Malformed OTLP JSON") from exc
    received = datetime.now(UTC).isoformat()
    with buffer_lock:
        for service, span in records:
            sequence += 1
            buffer.append({"sequence": sequence, "service": service, "span": span,
                           "received_at": received})
    return {"partialSuccess": {}}


@app.get("/spans")
async def read_spans(cursor: int = 0, limit: int = 1000):
    if ROLE != "trace-store":
        raise HTTPException(404)
    if cursor < 0 or not 1 <= limit <= 1000:
        raise HTTPException(422)
    with buffer_lock:
        first = buffer[0]["sequence"] if buffer else sequence + 1
        records = [record for record in buffer if record["sequence"] > cursor][:limit]
        return {"generation": generation, "head": sequence, "first": first,
                "records": records}


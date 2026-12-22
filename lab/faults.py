"""Bounded in-process lab interventions. Control transport binds pod loopback only."""
import asyncio
import json
import mmap
import os
import random
import time
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Event, Lock, Thread

from pydantic import BaseModel, ConfigDict, Field, model_validator
from typing import Literal

TARGETS = ("checkout", "inventory", "payment")


class Fault(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    family: Literal["latency", "errors", "cpu", "memory"]
    duration: int = Field(ge=1, le=120)
    intensity: int
    fraction: float = Field(gt=0, le=1)
    seed: int

    @model_validator(mode="after")
    def bounds(self):
        limits = {"latency": (10, 350), "errors": (1, 60), "cpu": (1, 30), "memory": (4, 24)}
        low, high = limits[self.family]
        if not low <= self.intensity <= high:
            raise ValueError("Fault intensity outside permitted bounds")
        return self


class FaultState:
    def __init__(self):
        self.lock = Lock()
        self.fault = None
        self.deadline = 0.0
        self.started = None
        self.ended = None
        self.rng = random.Random()
        self.applied = 0
        self.blocks = []

    def clear(self):
        with self.lock:
            self._clear()

    def _clear(self):
        if self.fault:
            self.ended = datetime.now(UTC).isoformat()
        self.fault = None
        for block in self.blocks:
            block.close()
        self.blocks.clear()

    def tick(self):
        with self.lock:
            if self.fault and time.monotonic() >= self.deadline:
                self._clear()
            elif self.fault and self.fault.family == "memory":
                if len(self.blocks) < self.fault.intensity:
                    block = mmap.mmap(-1, 1024 * 1024)
                    for offset in range(0, 1024 * 1024, 4096):
                        block[offset] = 1
                    self.blocks.append(block)
                    self.applied += 1

    def activate(self, fault):
        with self.lock:
            if self.fault:
                raise ValueError("An intervention is already active")
            self.fault = fault
            self.deadline = time.monotonic() + fault.duration
            self.started = datetime.now(UTC).isoformat()
            self.ended = None
            self.applied = 0
            self.rng = random.Random(fault.seed)

    def status(self):
        self.tick()
        with self.lock:
            return {"active": self.fault is not None, "started": self.started,
                    "ended": self.ended, "applied": self.applied, "allocated_mib": len(self.blocks)}

    async def apply(self):
        with self.lock:
            fault = self.fault
            if not fault or time.monotonic() >= self.deadline or fault.family == "memory":
                return False
            if self.rng.random() > fault.fraction:
                return False
            self.applied += 1
            error = fault.family == "errors" and self.rng.random() < fault.intensity / 100
        if fault.family == "latency":
            await asyncio.sleep(fault.intensity / 1000)
        elif fault.family == "cpu":
            deadline = time.thread_time() + fault.intensity / 1000
            while time.thread_time() < deadline:
                sum(i*i for i in range(256))
        return error


def revision_delay():
    # A bounded performance variant, expiring even if its controller disappears.
    if os.getenv("APP_VARIANT") == "b":
        try:
            remaining = float(os.environ["APP_VARIANT_UNTIL"]) - time.time()
            if 0 < remaining <= 180:
                return .25
        except (KeyError, ValueError):
            pass
    return 0.0


def start_control(state):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def reply(self, code, body):
            raw = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            self.reply(200, state.status()) if self.path == "/status" else self.reply(404, {})

        def do_POST(self):
            try:
                self.connection.settimeout(2)
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 <= size <= 2048:
                    raise ValueError("Invalid request size")
                body = json.loads(self.rfile.read(size))
                if self.path == "/activate":
                    state.activate(Fault.model_validate(body))
                elif self.path == "/clear" and body == {}:
                    state.clear()
                else:
                    raise ValueError("Invalid action")
                self.reply(200, state.status())
            except (ValueError, OSError):
                self.reply(400, {"error": "Invalid control request"})

    server = HTTPServer(("127.0.0.1", 8081), Handler)
    stop = Event()
    worker = Thread(target=server.serve_forever, daemon=True)
    worker.start()

    def expire():
        while not stop.wait(1):
            state.tick()

    timer = Thread(target=expire, daemon=True)
    timer.start()

    def close():
        stop.set()
        server.shutdown()
        server.server_close()
        worker.join(3)
        timer.join(3)
        state.clear()
    return close


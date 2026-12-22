"""Reproducible bounded HTTP workload through the verified Gateway forward."""
import math
import random
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from statistics import median
from threading import Event

from pydantic import Field

from ..models import Contract
from .http import get_json
from .infrastructure import LabError


class TrafficConfig(Contract):
    duration: int = Field(default=30, ge=1, le=600)
    rate: float = Field(default=5, gt=0, le=100)
    concurrency: int = Field(default=8, ge=1, le=32)
    seed: int = 42
    timeout: float = Field(default=4, gt=0, le=10)
    max_requests: int = Field(default=10000, ge=1, le=20000)
    profile: str = "normal"


def percentile(values: list[float], p: float) -> float | None:
    if not values:
        return None
    values = sorted(values)
    index = (len(values)-1)*p
    lower = math.floor(index)
    upper = math.ceil(index)
    return round(values[lower] + (values[upper]-values[lower])*(index-lower), 3)


def generate(base: str, config: TrafficConfig, stop: Event | None = None) -> dict:
    if config.profile not in ("normal", "burst"):
        raise ValueError("unknown traffic profile")
    stop = stop or Event()
    rng = random.Random(config.seed)

    def request(product: int, quantity: int) -> tuple[bool, float]:
        started = time.monotonic()
        try:
            response = get_json(base, "/checkout", payload={"product": product, "quantity": quantity},
                                timeout=config.timeout)
            success = response.get("accepted") is True
        except LabError:
            success = False
        return success, (time.monotonic()-started)*1000

    started = time.monotonic()
    deadline = started + config.duration
    scheduled = started
    results = []
    submitted = 0
    pending = set()
    with ThreadPoolExecutor(max_workers=config.concurrency) as executor:
        try:
            while not stop.is_set() and time.monotonic() < deadline and submitted < config.max_requests:
                now = time.monotonic()
                if len(pending) == config.concurrency or now < scheduled:
                    if pending:
                        done, pending = wait(pending, timeout=min(0.1, max(0.01, scheduled-now)),
                                             return_when=FIRST_COMPLETED)
                        results.extend(job.result() for job in done)
                    else:
                        stop.wait(min(0.1, max(0.0, scheduled-now)))
                    continue
                pending.add(executor.submit(request, rng.randint(1, 5), rng.randint(1, 3)))
                submitted += 1
                fraction = (now-started)/config.duration
                rate = min(100, config.rate*2) if config.profile == "burst" and .4 <= fraction < .6 else config.rate
                scheduled = max(scheduled, now) + 1/rate
        except KeyboardInterrupt:
            stop.set()
        finally:
            results.extend(job.result() for job in pending)
    elapsed = time.monotonic()-started
    latencies = [duration for _, duration in results]
    successful = sum(ok for ok, _ in results)
    total = len(results)
    return {
        "total": total, "successful": successful, "failed": total-successful,
        "duration_seconds": round(elapsed, 3), "throughput": round(total/elapsed, 3),
        "median_ms": round(median(latencies), 3) if latencies else None,
        "p95_ms": percentile(latencies, .95), "p99_ms": percentile(latencies, .99),
        "error_rate": (total-successful)/total if total else None,
    }


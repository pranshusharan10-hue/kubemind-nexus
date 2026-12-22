"""Prometheus instant-vector queries with explicit process/HTTP semantics."""
from datetime import UTC, datetime
from math import isfinite
from uuid import UUID, uuid5

from ..models import Measurement, Metric, Source, UNITS
from .http import get_json
from .infrastructure import NAMESPACE, SERVICES, LabError

# The lab ConfigMap scrapes every five seconds; rate queries use 30-second windows.
SCRAPE_INTERVAL_SECONDS = 5
RATE_WINDOW_SECONDS = 30
REQUEST_RATE = "sum by (service) (rate(shop_requests_total[30s]))"
ERROR_RATE = ('sum by (service) (rate(shop_requests_total{outcome="error"}[30s]))'
              f" / ({REQUEST_RATE} > 0)")
DOWNSTREAM_RATE = "sum by (service) (rate(shop_downstream_requests_total[30s]))"
QUERIES = {
    Measurement.REQUEST_COUNT: "sum by (service) (shop_requests_total)",
    Measurement.THROUGHPUT: REQUEST_RATE,
    Measurement.ERROR: ERROR_RATE,
    Measurement.LATENCY: "1000 * histogram_quantile(0.95, sum by (service, le) "
                         "(rate(shop_request_duration_seconds_bucket[30s])))",
    Measurement.LATENCY_P50: "1000 * histogram_quantile(0.50, sum by (service, le) "
                             "(rate(shop_request_duration_seconds_bucket[30s])))",
    Measurement.LATENCY_P99: "1000 * histogram_quantile(0.99, sum by (service, le) "
                             "(rate(shop_request_duration_seconds_bucket[30s])))",
    Measurement.PROCESS_CPU_TIME: "sum by (service) (process_cpu_seconds_total)",
    Measurement.PROCESS_CPU: "sum by (service) (rate(process_cpu_seconds_total[30s]))",
    Measurement.PROCESS_RSS: "sum by (service) (process_resident_memory_bytes)",
    Measurement.IN_FLIGHT: "sum by (service) (shop_in_flight_requests)",
    Measurement.DOWNSTREAM_LATENCY: "1000 * histogram_quantile(0.95, sum by (service, le) "
                                    "(rate(shop_downstream_duration_seconds_bucket[30s])))",
    Measurement.DOWNSTREAM_ERROR:
        'sum by (service) (rate(shop_downstream_requests_total{outcome="error"}[30s]))'
        f" / ({DOWNSTREAM_RATE} > 0)",
    Measurement.REQUEST_DURATION_BUCKET:
        "sum by (service, le) (shop_request_duration_seconds_bucket)",
    Measurement.DOWNSTREAM_DURATION_BUCKET:
        "sum by (service, le) (shop_downstream_duration_seconds_bucket)",
}


def parse_vector(payload: dict, measurement: Measurement, run_id: UUID,
                 observed_at: datetime) -> list[Metric]:
    if payload.get("status") != "success" or payload.get("data", {}).get("resultType") != "vector":
        raise LabError("Prometheus did not return a successful instant vector")
    result = []
    for sample in payload["data"]["result"]:
        service = sample["metric"].get("service")
        if service not in SERVICES:
            continue
        raw_time, raw_value = sample["value"]
        value = float(raw_value)
        if not isfinite(value):
            # No requests, unavailable histogram or undefined ratio is absent evidence.
            continue
        event = datetime.fromtimestamp(float(raw_time), UTC)
        if event > observed_at:
            raise LabError("Prometheus evaluation timestamp is ahead of recorder clock")
        if value < 0:
            raise LabError("Prometheus returned negative measurement")
        boundary = sample["metric"].get("le")
        result.append(Metric(
            observation_id=uuid5(
                run_id, f"prometheus:{service}:{measurement}:{event.isoformat()}:{boundary}",
            ),
            run_id=run_id, source=Source.PROMETHEUS, provenance="prometheus-promql-v1",
            namespace=NAMESPACE, service=service, event_time=event, observed_at=observed_at,
            measurement=measurement, value=value, unit=UNITS[measurement],
            histogram_upper_seconds=boundary,
        ))
    return result


def scrape_health(base: str) -> dict[str, bool]:
    payload = get_json(base, "/api/v1/targets")
    if payload.get("status") != "success":
        raise LabError("Prometheus targets unavailable")
    targets = payload["data"]["activeTargets"]
    return {service: any(t["labels"].get("service") == service and t["health"] == "up"
                         for t in targets) for service in SERVICES}


def recovery_freshness(base: str, newer_than: datetime) -> dict:
    """Check raw scrape timestamps, rather than instant-vector evaluation timestamps."""
    health = scrape_health(base)
    payload = get_json(base, "/api/v1/query", {
        "query": "min by (service) (timestamp(shop_requests_total))",
    })
    if payload.get("status") != "success" or payload.get("data", {}).get("resultType") != "vector":
        raise LabError("Prometheus scrape timestamp query unavailable")
    checked = datetime.now(UTC)
    samples = {}
    for sample in payload["data"]["result"]:
        service = sample["metric"].get("service")
        if service not in SERVICES:
            continue
        # The *value* of timestamp() is the raw sample timestamp. The vector's
        # timestamp is query evaluation time and cannot prove scrape freshness.
        raw = float(sample["value"][1])
        if not isfinite(raw):
            continue
        timestamp = datetime.fromtimestamp(raw, UTC)
        age = (checked-timestamp).total_seconds()
        samples[service] = {
            "scraped_at": timestamp.isoformat(), "age_seconds": age,
            "fresh": bool(health[service] and timestamp >= newer_than
                          and 0 <= age <= 2*SCRAPE_INTERVAL_SECONDS),
        }
    return {"checked_at": checked.isoformat(), "newer_than": newer_than.isoformat(),
            "samples": samples, "scrape_health": health,
            "ready": all(samples.get(service, {}).get("fresh", False) for service in SERVICES)}


def collect(base: str, run_id: UUID) -> tuple[list[Metric], list[str]]:
    observations = []
    health = scrape_health(base)
    issues = [f"{service}: scrape unavailable" for service, up in health.items() if not up]
    # A common evaluation timestamp avoids comparing different instants.
    at = datetime.now(UTC).timestamp()
    for measurement, expression in QUERIES.items():
        try:
            payload = get_json(base, "/api/v1/query", {"query": expression, "time": at})
            observations.extend(point for point in parse_vector(
                payload, measurement, run_id, datetime.now(UTC),
            ) if health[point.service])
        except (LabError, ValueError, KeyError, TypeError, OverflowError):
            issues.append(f"{measurement.value}: unavailable or invalid")
    if not observations:
        raise LabError("No Prometheus measurements returned")
    return observations, issues


"""Shared ingestion entry point for synthetic and future telemetry collectors."""
from collections.abc import Iterable

from .models import Run, Telemetry
from .storage import Store


def ingest(store: Store, run: Run, observations: Iterable[Telemetry]) -> int:
    return store.ingest(run, observations)


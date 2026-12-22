"""Common time boundary for graph reconstruction and feature extraction."""
from datetime import timedelta
from hashlib import sha256
from uuid import UUID

from pydantic import Field, model_validator

from ..models import Contract, Span
from ..replay import Snapshot


class AnalysisConfig(Contract):
    lookback_seconds: int = Field(default=120, ge=30, le=600)
    recent_seconds: int = Field(default=20, ge=5, le=120)
    graph_seconds: int = Field(default=45, ge=5, le=600)
    sustained_samples: int = Field(default=3, ge=2, le=10)
    minimum_history: int = Field(default=5, ge=3, le=30)
    minimum_evidence: float = Field(default=.45, ge=0, le=1)
    minimum_score: float = Field(default=.35, ge=0, le=5)
    ambiguity_margin: float = Field(default=.12, ge=0, le=1)

    @model_validator(mode="after")
    def validate_windows(self):
        if self.recent_seconds >= self.lookback_seconds or self.graph_seconds > self.lookback_seconds:
            raise ValueError("Recent and graph windows must fit the historical window")
        return self


def recent_seconds(config: AnalysisConfig, cadence: int) -> int:
    # A three-sample test needs at least three nominal sampling intervals.
    # This matters for Phase 1 simulations recorded every ten seconds.
    return max(config.recent_seconds, config.sustained_samples*cadence)


def visible(snapshot: Snapshot, config: AnalysisConfig, at=None) -> Snapshot:
    cutoff = at or snapshot.at
    if cutoff > snapshot.at:
        raise ValueError("Cannot construct a future snapshot from past evidence")
    start = cutoff-timedelta(seconds=config.lookback_seconds)
    selected = {}
    for item in snapshot.observations:
        if start <= item.event_time <= cutoff and item.observed_at <= cutoff:
            previous = selected.get(item.observation_id)
            if previous is None or (item.observed_at, item.model_dump_json()) < (
                previous.observed_at, previous.model_dump_json()
            ):
                selected[item.observation_id] = item
    # Strip recording quality even when a caller constructed its own Snapshot.
    run = snapshot.run.model_copy(update={"recording": None})
    return Snapshot(run, cutoff, tuple(sorted(selected.values(),
                    key=lambda o: (o.event_time, str(o.observation_id)))))


def retained(trace_id: UUID, percent: int, seed: int) -> bool:
    if not 0 <= percent <= 100:
        raise ValueError("Trace retention must be between 0 and 100")
    value = int.from_bytes(sha256(f"{seed}:{trace_id}".encode()).digest(), "big")
    return value * 100 < percent * (1 << 256)


def sample_traces(snapshot: Snapshot, percent: int, seed: int = 42) -> Snapshot:
    if not 0 <= percent <= 100:
        raise ValueError("Trace retention must be between 0 and 100")
    choices = {}
    items = []
    for item in snapshot.observations:
        if isinstance(item, Span):
            if item.trace_id not in choices:
                choices[item.trace_id] = retained(item.trace_id, percent, seed)
            if not choices[item.trace_id]:
                continue
        items.append(item)
    return Snapshot(snapshot.run, snapshot.at, tuple(items))


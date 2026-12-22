from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import UUID

from .models import Run, Telemetry
from .storage import Store, timestamp


@dataclass(frozen=True)
class Snapshot:
    run: Run
    at: datetime
    observations: tuple[Telemetry, ...]


@dataclass(frozen=True)
class Replay:
    store: Store
    run_id: UUID
    at: datetime

    def __post_init__(self) -> None:
        timestamp(self.at)
        self.store.run(self.run_id)

    def seek(self, at: datetime) -> "Replay":
        return Replay(self.store, self.run_id, at)

    def step(self, seconds: float) -> "Replay":
        return self.seek(self.at + timedelta(seconds=seconds))

    def snapshot(
        self, window_seconds: int | None = None, service: str | None = None,
    ) -> Snapshot:
        if window_seconds is not None and window_seconds < 0:
            raise ValueError("window must be nonnegative")
        start = self.at - timedelta(seconds=window_seconds) if window_seconds is not None else None
        run = self.store.run(self.run_id).model_copy(update={"recording": None})
        return Snapshot(run, self.at, tuple(self.store.query(
            self.run_id, start=start, available_at=self.at, service=service,
        )))


"""Evaluator-owned labels. Investigation code has no dependency on this module."""
from datetime import datetime
from pathlib import Path
from uuid import UUID

from .models import Contract


class GroundTruth(Contract):
    run_id: UUID
    scenario: str
    root_service: str | None
    incident_start: datetime | None


class TruthStore:
    def __init__(self, directory: Path):
        self.directory = directory
        self.directory.mkdir(parents=True, exist_ok=True)

    def save(self, truth: GroundTruth) -> None:
        path = self.directory / f"{truth.run_id}.json"
        with path.open("x", encoding="utf-8") as stream:
            stream.write(truth.model_dump_json(indent=2))

    def read(self, run_id: UUID) -> GroundTruth:
        return GroundTruth.model_validate_json(
            (self.directory / f"{run_id}.json").read_text(encoding="utf-8")
        )


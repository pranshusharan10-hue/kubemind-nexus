import json
import logging
import os
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from dotenv import load_dotenv


@dataclass(frozen=True)
class Settings:
    data_dir: Path
    log_level: str = "INFO"

    @classmethod
    def from_env(cls) -> "Settings":
        load_dotenv()
        return cls(
            Path(os.getenv("KUBEMIND_DATA_DIR", "data")),
            os.getenv("KUBEMIND_LOG_LEVEL", "INFO"),
        )


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        return json.dumps({
            "timestamp": datetime.now(UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        })


def configure_logging(settings: Settings) -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=settings.log_level, handlers=[handler])


class NexusError(Exception):
    """Expected application error."""


class NotFound(NexusError):
    """Unknown telemetry run."""


class InvalidBundle(NexusError):
    """Invalid, conflicting or corrupted telemetry."""


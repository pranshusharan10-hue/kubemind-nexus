"""SQLite index and immutable gzip JSONL batches."""

import gzip
import hashlib
import json
import os
import zlib
import sqlite3
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid4

from pydantic import ValidationError

from .config import InvalidBundle, NotFound
from .models import TELEMETRY, Run, Source, Telemetry


def timestamp(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timezone-aware timestamp required")
    return value.astimezone(UTC).isoformat(timespec="microseconds")


def encode(observations: Iterable[Telemetry]) -> bytes:
    return b"".join(item.model_dump_json().encode() + b"\n" for item in observations)


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class Store:
    def __init__(self, root: Path):
        self.root = root
        self.bundle_dir = root / "bundles"
        self.bundle_dir.mkdir(parents=True, exist_ok=True)
        with self.connect() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS runs (id TEXT PRIMARY KEY, json TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS batches (id TEXT PRIMARY KEY, sha TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS observations (
                    run TEXT NOT NULL REFERENCES runs(id),
                    id TEXT NOT NULL, event TEXT NOT NULL, observed TEXT NOT NULL,
                    service TEXT NOT NULL, kind TEXT NOT NULL,
                    batch TEXT NOT NULL REFERENCES batches(id), line INTEGER NOT NULL,
                    sha TEXT NOT NULL, PRIMARY KEY (run, id)
                );
                CREATE INDEX IF NOT EXISTS observation_window
                    ON observations(run, event, observed);
            """)

    @contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        db = sqlite3.connect(self.root / "index.sqlite3", timeout=30)
        try:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA foreign_keys=ON")
            with db:
                yield db
        finally:
            db.close()

    def run(self, run_id: UUID) -> Run:
        with self.connect() as db:
            row = db.execute("SELECT json FROM runs WHERE id=?", (str(run_id),)).fetchone()
        if row is None:
            raise NotFound(f"Unknown run {run_id}")
        return Run.model_validate_json(row["json"])

    def runs(self) -> list[Run]:
        with self.connect() as db:
            return [Run.model_validate_json(row["json"]) for row in db.execute(
                "SELECT json FROM runs ORDER BY id"
            )]

    def ingest(self, run: Run, observations: Iterable[Telemetry]) -> int:
        # Validate all input before writing. Serialized writers make duplicate checks atomic.
        unique: dict[UUID, Telemetry] = {}
        sources = (
            {Source.KUBERNETES, Source.PROMETHEUS, Source.OPENTELEMETRY}
            if run.source == Source.LOCAL_KUBERNETES else {run.source}
        )
        for item in observations:
            item = TELEMETRY.validate_python(item)
            if item.run_id != run.run_id or item.source not in sources:
                raise InvalidBundle("Observation run or source differs from run metadata")
            old = unique.get(item.observation_id)
            if old is not None and old != item:
                raise InvalidBundle("Conflicting observation ID in batch")
            unique[item.observation_id] = item
        path = None
        try:
            with self.connect() as db:
                db.execute("BEGIN IMMEDIATE")
                existing = db.execute(
                    "SELECT json FROM runs WHERE id=?", (str(run.run_id),)
                ).fetchone()
                if existing and Run.model_validate_json(existing["json"]) != run:
                    raise InvalidBundle("Conflicting run metadata")
                db.execute("INSERT OR IGNORE INTO runs VALUES (?,?)",
                           (str(run.run_id), run.model_dump_json()))

                new = []
                for item in unique.values():
                    previous = db.execute(
                        "SELECT sha FROM observations WHERE run=? AND id=?",
                        (str(run.run_id), str(item.observation_id)),
                    ).fetchone()
                    if previous:
                        if previous["sha"] != digest(encode([item])):
                            raise InvalidBundle("Conflicting duplicate observation")
                    else:
                        new.append(item)
                if not new:
                    return 0

                batch = str(uuid4())
                payload = encode(new)
                path = self.bundle_dir / f"{batch}.jsonl.gz"
                with path.open("xb") as stream:
                    stream.write(gzip.compress(payload, mtime=0))
                    stream.flush()
                    os.fsync(stream.fileno())
                db.execute("INSERT INTO batches VALUES (?,?)", (batch, digest(payload)))
                db.executemany("INSERT INTO observations VALUES (?,?,?,?,?,?,?,?,?)", [
                    (str(run.run_id), str(item.observation_id), timestamp(item.event_time),
                     timestamp(item.observed_at), item.service, item.kind, batch, index,
                     digest(encode([item])))
                    for index, item in enumerate(new)
                ])
            return len(new)
        except BaseException:
            if path is not None:
                path.unlink(missing_ok=True)
            raise

    def query(
        self, run_id: UUID, *, start: datetime | None = None,
        end: datetime | None = None, available_at: datetime | None = None,
        service: str | None = None, kind: str | None = None,
        limit: int | None = None, offset: int = 0,
    ) -> list[Telemetry]:
        self.run(run_id)
        if start and end and start > end:
            raise ValueError("start must be at or before end")
        if offset < 0 or (limit is not None and limit < 1):
            raise ValueError("invalid pagination")
        clauses = ["o.run=?"]
        values: list[str | int] = [str(run_id)]
        for column, operator, value in (
            ("event", ">=", timestamp(start) if start else None),
            ("event", "<=", timestamp(end) if end else None),
            ("event", "<=", timestamp(available_at) if available_at else None),
            ("observed", "<=", timestamp(available_at) if available_at else None),
            ("service", "=", service), ("kind", "=", kind),
        ):
            if value is not None:
                clauses.append(f"o.{column}{operator}?")
                values.append(value)
        sql = ("SELECT o.*, b.sha AS batch_sha FROM observations o "
               "JOIN batches b ON o.batch=b.id WHERE " + " AND ".join(clauses)
               + " ORDER BY o.event, o.id LIMIT ? OFFSET ?")
        values.extend([limit if limit is not None else -1, offset])
        with self.connect() as db:
            rows = db.execute(sql, values).fetchall()
        batches: dict[str, list[bytes]] = {}
        result = []
        try:
            for row in rows:
                batch = str(UUID(row["batch"]))
                if batch not in batches:
                    payload = gzip.decompress((self.bundle_dir / f"{batch}.jsonl.gz").read_bytes())
                    if digest(payload) != row["batch_sha"]:
                        raise InvalidBundle("Stored batch failed integrity check")
                    batches[batch] = payload.splitlines(keepends=True)
                line = batches[batch][row["line"]]
                if digest(line) != row["sha"]:
                    raise InvalidBundle("Stored observation failed integrity check")
                result.append(TELEMETRY.validate_json(line))
        except (OSError, EOFError, ValueError, IndexError, zlib.error) as exc:
            raise InvalidBundle("Unreadable stored telemetry") from exc
        return result

    def export_bundle(self, run_id: UUID, destination: Path) -> None:
        run = self.run(run_id)
        payload = encode(self.query(run_id))
        header = json.dumps({
            "bundle_version": 1, "run": run.model_dump(mode="json"),
            "sha256": digest(payload),
        }).encode() + b"\n"
        with destination.open("xb") as stream:
            stream.write(gzip.compress(header + payload, mtime=0))

    def import_bundle(self, source: Path) -> int:
        try:
            raw = gzip.decompress(source.read_bytes())
            header, payload = raw.split(b"\n", 1)
            manifest = json.loads(header)
            if manifest["bundle_version"] != 1 or digest(payload) != manifest["sha256"]:
                raise InvalidBundle("Unsupported bundle version or integrity failure")
            run = Run.model_validate(manifest["run"])
            observations = [TELEMETRY.validate_json(line) for line in payload.splitlines()]
        except (OSError, EOFError, ValueError, TypeError, KeyError, ValidationError, zlib.error) as exc:
            raise InvalidBundle("Malformed telemetry bundle") from exc
        return self.ingest(run, observations)


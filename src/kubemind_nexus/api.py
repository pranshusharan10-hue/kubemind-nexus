from pathlib import Path
from typing import Annotated
from uuid import UUID

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse
from pydantic import AwareDatetime

from .anomaly import Finding, detect
from .config import NexusError, NotFound, Settings, configure_logging
from .investigation import Investigation, investigate
from .models import Run, Telemetry
from .replay import Replay
from .storage import Store

Time = Annotated[AwareDatetime, Query()]
OptionalTime = Annotated[AwareDatetime | None, Query()]
Limit = Annotated[int, Query(ge=1, le=10000)]
Offset = Annotated[int, Query(ge=0)]


def create_app(data_dir: Path | None = None) -> FastAPI:
    settings = Settings.from_env()
    configure_logging(settings)
    store = Store(data_dir or settings.data_dir)
    app = FastAPI(title="KubeMind Nexus", version="0.1.0")

    @app.exception_handler(NexusError)
    async def application_error(request: Request, exc: NexusError) -> JSONResponse:
        return JSONResponse(status_code=404 if isinstance(exc, NotFound) else 409,
                            content={"detail": str(exc)})

    @app.exception_handler(ValueError)
    async def value_error(request: Request, exc: ValueError) -> JSONResponse:
        return JSONResponse(status_code=422, content={"detail": str(exc)})

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok", "application": "KubeMind Nexus"}

    @app.get("/api/v1/runs")
    def runs(limit: Limit = 100, offset: Offset = 0) -> list[Run]:
        return store.runs()[offset:offset + limit]

    @app.get("/api/v1/runs/{run_id}")
    def run(run_id: UUID) -> Run:
        return store.run(run_id)

    def telemetry_endpoint(kind: str):
        def endpoint(
            run_id: UUID, at: Time, start: OptionalTime = None, end: OptionalTime = None,
            service: str | None = None, limit: Limit = 1000, offset: Offset = 0,
        ) -> list[Telemetry]:
            return store.query(run_id, start=start, end=end, available_at=at,
                               service=service, kind=kind, limit=limit, offset=offset)
        return endpoint

    for route, kind in (("services", "service"), ("metrics", "metric"), ("traces", "span"),
                        ("events", "event"), ("deployments", "deployment_change")):
        app.add_api_route(f"/api/v1/runs/{{run_id}}/{route}", telemetry_endpoint(kind),
                          methods=["GET"], name=route)

    @app.get("/api/v1/runs/{run_id}/replay")
    def replay(
        run_id: UUID, at: Time, window_seconds: Annotated[int, Query(ge=1)] = 300,
        service: str | None = None, limit: Limit = 1000, offset: Offset = 0,
    ) -> dict:
        snapshot = Replay(store, run_id, at).snapshot(window_seconds, service)
        return {"at": snapshot.at, "run": snapshot.run,
                "observations": snapshot.observations[offset:offset + limit],
                "total": len(snapshot.observations)}

    @app.get("/api/v1/runs/{run_id}/anomalies")
    def anomalies(run_id: UUID, at: Time, service: str | None = None) -> list[Finding]:
        return detect(Replay(store, run_id, at).snapshot(service=service))

    @app.get("/api/v1/runs/{run_id}/investigation")
    def investigation(run_id: UUID, at: Time) -> Investigation:
        return investigate(Replay(store, run_id, at).snapshot())

    return app


# KubeMind Nexus

KubeMind Nexus is an open-source-oriented Kubernetes incident investigation platform. Operators face fragmented telemetry when service degradation propagates across dependent workloads. The project aims to reconstruct incident history, identify anomalous services with explainable evidence, and eventually evaluate root cause ranking quantitatively.

This is an independent implementation inspired by an earlier team hackathon concept. Phase 1 uses exclusively synthetic telemetry. The platform is an experimental local statistical baseline.

## Current capabilities

- Versioned, validated service metadata, metrics, traces, events and deployment changes.
- SQLite indexing and compressed, integrity-checked telemetry bundles with idempotent imports.
- Six seeded synthetic scenarios, separate evaluator labels, and historical replay using event and arrival times.
- Median/MAD-based sustained anomaly detection, missing telemetry detection, and explainable suspect ranking.
- Local CLI and versioned FastAPI routes.

## Setup

Install Python 3.12 and [uv](https://docs.astral.sh/uv/). Windows PowerShell from the repository root:

```powershell
& 'C:\Users\Prans\AppData\Local\Programs\Python\Python312\python.exe' -m venv .venv
uv sync --locked --python .venv\Scripts\python.exe
& .venv\Scripts\kubemind.exe doctor
& .venv\Scripts\kubemind.exe demo
```

Substitute your own Python 3.12 path on other Windows installations.

Linux:

```bash
uv venv --python 3.12
uv sync --locked
uv run kubemind doctor
uv run kubemind demo
```

The commands below use `uv run` on either platform. Alternatively use the local virtual environment's executable. Copy .env.example to .env to customize the data directory and log level. The CLI global option `--data-dir` overrides the environment.

## CLI and replay

```text
uv run kubemind init
uv run kubemind simulate --scenario inventory-latency --seed 42
uv run kubemind runs
uv run kubemind info RUN_ID
uv run kubemind replay RUN_ID --at 2025-01-01T00:02:30Z --window 60
uv run kubemind anomalies RUN_ID --at 2025-01-01T00:09:50Z
uv run kubemind investigate RUN_ID --at 2025-01-01T00:09:50Z
uv run kubemind export RUN_ID run.jsonl.gz
uv run kubemind import run.jsonl.gz
uv run kubemind serve
```

Replace RUN_ID with the UUID printed by simulate. The default demo generates an inventory latency incident and compares earlier healthy operation with a later investigation. Output is formatted JSON suitable for scripting. Scenario options are healthy, inventory-latency, cpu-saturation, memory-growth, missing-telemetry, traffic-burst. Use simulate --help for timing, interval, traffic and severity.

The simulation uses a fixed UTC epoch for reproducible time series. Identical seed and configuration reproduce measurement values and span timings; an explicit run ID in the Python generator reproduces all identifiers as well. CLI runs receive fresh opaque UUIDs.

## API

Start with `uv run kubemind serve`. Local API at http://127.0.0.1:8000, interactive Swagger at http://127.0.0.1:8000/docs. Telemetry and analysis requests require the timezone-aware `at` replay parameter. For example:

```text
GET /api/v1/runs/RUN_ID/investigation?at=2025-01-01T00:09:50Z
GET /api/v1/runs/RUN_ID/metrics?at=2025-01-01T00:09:50Z&service=inventory&limit=20
```

## Quality checks

```text
uv run ruff check .
uv run pytest
```

See [architecture](docs/architecture.md), [development progress](docs/progress.md), and [roadmap](docs/roadmap.md).

## Limitations

Phase 1 is a single-machine experiment with synthetic sample metrics and representative traces. Missing observations are flagged by expected sampling cadence. Statistical deviations cannot establish causation; gradual and sustained patterns can adapt into the rolling baseline. The gzip batch format and SQLite index target local workloads. Real cluster collection, fault injection, graph reconstruction, advanced ML, dashboard, and external benchmarks are planned in later phases.


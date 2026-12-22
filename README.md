# KubeMind Nexus

KubeMind Nexus is an open-source-oriented Kubernetes incident investigation platform. Operators face fragmented telemetry when service degradation propagates across dependent workloads. The project aims to reconstruct incident history, identify anomalous services with explainable evidence, and eventually evaluate root cause ranking quantitatively.

This is an independent implementation inspired by an earlier team hackathon concept. The platform supports both deterministic synthetic telemetry and actual recordings from a local Kubernetes lab. It uses an experimental statistical baseline.

## Current capabilities

- Versioned, validated service metadata, metrics, traces, events and deployment changes.
- SQLite indexing and compressed, integrity-checked telemetry bundles with idempotent imports.
- Six seeded synthetic scenarios, separate evaluator labels, and historical replay using event and arrival times.
- Median/MAD-based sustained anomaly detection, missing telemetry detection, and explainable suspect ranking.
- Local CLI and versioned FastAPI routes.
- Dedicated kind lab with four deployed e-commerce workloads, Prometheus and OpenTelemetry Collector.
- Bounded normal/burst HTTP traffic, read-only Kubernetes metadata collection, real OTLP traces, and unified multi-source recordings.

## Setup

Install Python 3.12 and [uv](https://docs.astral.sh/uv/). Windows PowerShell from the repository root:

```powershell
py -3.12 -m venv .venv
uv sync --locked --python .venv\Scripts\python.exe
& .venv\Scripts\kubemind.exe doctor
& .venv\Scripts\kubemind.exe demo
```

If the Python launcher does not list Python 3.12, invoke your installed Python 3.12 executable by its path. Reuse the existing project-local environment if already configured.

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

## Phase 2 Kubernetes lab

With Docker Desktop running in Linux container mode, follow [Kubernetes setup and troubleshooting](docs/kubernetes.md) to install verified project-local tools. From the repository root:

```powershell
& .venv/Scripts/kubemind.exe doctor --lab
& .venv/Scripts/kubemind.exe lab up
& .venv/Scripts/kubemind.exe lab status
& .venv/Scripts/kubemind.exe lab demo --duration 75 --interval 5 --rate 5
& .venv/Scripts/kubemind.exe lab down
```

The demo returns a real run ID, per-source completeness, traffic counts, cross-service trace relationships and historical investigation results. Run info and the existing API expose recording metadata. Use lab capture for ambient telemetry or lab traffic for a bounded independent workload. A partial/interrupted capture is saved with its actual status.

The lab uses an ignored project-local kubeconfig. Temporary local forwards are cleaned up after commands and down preserves recorded data. The offline synthetic commands remain usable without Docker.

## Phase 3 controlled experiments

The local lab supports bounded application latency, errors, CPU computation, controlled memory growth, reversible application revisions and negative controls. See [experiment and dataset guide](docs/experiments.md) for safety, validity criteria, splits and evaluation methodology.

```powershell
& .venv/Scripts/kubemind.exe lab up
& .venv/Scripts/kubemind.exe experiments doctor
& .venv/Scripts/kubemind.exe experiments plan --profile full
& .venv/Scripts/kubemind.exe experiments status --profile full --seed 42
& .venv/Scripts/kubemind.exe experiments validate --profile full --seed 42
```

The 72-case research study is deferred until the engineering implementation of Phases 4, 5 and 6 is complete. Engineering uses existing recorded telemetry and deterministic fixtures. The existing full-42 checkpoint is retained. When ready for deferred dataset generation, `experiments resume --profile full --seed 42 --retry-failed` skips valid cases and retries failed cases. See the experiment guide for bounded standalone revision diagnostics. Holdout reports require `--split test`. Valid real recordings use the existing telemetry store; evaluator labels and checkpoints are under the ignored data/experiments/v1 directory. Final research results remain pending full dataset generation and validation.

## Phase 4 offline investigation

Dynamic trace graphs, robust temporal features, explainable localization, CPU-only Logistic Regression and Random Forest, hybrid comparison, abstention, trace retention and ablation infrastructure are implemented. Run the available-recording pipeline without Kubernetes:

```powershell
& .venv/Scripts/kubemind.exe analysis pipeline --profile available --seed 42
```

See [Phase 4 intelligence and evaluation](docs/intelligence.md) for current preliminary measurements, API contracts, safe model handling and the deferred full-dataset PowerShell workflow. Model fitting and final research results are pending sufficient validated independent runs.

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

KubeMind Nexus targets a single-machine local lab. Prometheus process measurements differ from container-limit metrics. Trace storage before recording is bounded and can lose data on restart; missing and incomplete evidence is explicitly reported. Statistical deviations cannot establish causation, and sustained patterns can adapt into the rolling baseline. Controlled application-level experiments and offline graph investigation are implemented. Dashboard development and external benchmarks are planned in later phases.


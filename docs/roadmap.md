# Six-phase roadmap

1. **Backend foundation (complete)** — typed telemetry contracts, local storage and ingestion, deterministic simulation, time-travel replay and statistical baseline.
2. **Local Kubernetes integration (complete)** — kind, Docker-based microservices, Prometheus, OpenTelemetry, Kubernetes event collection.
3. **Fault injection laboratory (complete, smoke verified)** — controlled failure experiments, real telemetry recording and isolated ground-truth dataset generation.
4. **Advanced investigation (engineering implemented)** — graph-based dependency reconstruction, explainable root cause ranking, machine learning, temporal correlation, telemetry sampling experiments and preliminary offline evaluation. Final model fitting and held-out research evaluation remain deferred.
5. **Frontend (next)** — React, TypeScript and Vite dashboard, interactive service graph, incident time travel, evidence visualization and comparison using existing recordings and the Phase 4 API.
6. **Benchmarking and release** — external RCAEval dataset integration, benchmarking, optimization, release verification and comprehensive documentation.

Each phase is independently verified before the next begins.

Engineering of Phases 4–6 uses existing recorded telemetry and deterministic fixtures. The full 72-case research dataset is generated and validated afterward by resuming the saved full-42 checkpoint. Training, benchmarking and final held-out evaluation must be independently runnable through standalone CLI commands in PowerShell. Final research results remain pending until the complete dataset has been generated and validated.


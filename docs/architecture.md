# Architecture

KubeMind Nexus is a modular monolith with separate ingestion, indexed storage, replay, investigation, evaluation and API layers.

```mermaid
flowchart TD
    S[Synthetic generator] --> I[Ingestion]
    S --> E[Evaluator label store]
    I --> DB[SQLite run and observation index]
    I --> G[Immutable gzip JSONL batches]
    DB --> R[Replay snapshot]
    G --> R
    R --> A[Statistical anomaly detection]
    A --> X[Suspect ranking]
    X --> C[CLI and REST API]
    R --> C
    X -. evaluator comparison .-> V[Future evaluation harness]
    E --> V
```

## Contracts and data flow

models.py validates schema version 1. Observation IDs are scoped to opaque runs, with source, service, namespace, provenance, event and arrival timestamps. CPU represents fraction of CPU limit; memory is bytes, latency milliseconds, throughput requests per second, errors fraction of requests. Optional measurements are absent when unavailable.

simulation.py models gateway, checkout, inventory and payment, with nested representative request spans. evaluator metadata contains injected scenario and onset and is written separately by the simulation CLI; it is absent from bundles, run metadata and replay snapshots.

storage.py uses Python's SQLite interface; direct parameterized SQL is sufficient for the small schema and transactional indexing. Batches are immutable gzip JSONL with SHA-256 digests; SQLite stores run metadata, event/arrival indexes, digest and line references. Serialized writers resolve duplicate IDs and reject conflicting records. A failed write rolls back database changes. An abrupt process termination can leave an unreferenced batch for manual cleanup.

Replay filters both event and arrival timestamps before building a snapshot. Forward and backward seeks independently reconstruct the available evidence, with no full-run normalization. Detection compares three recent samples against five or more prior samples using median, median absolute deviation and measurement-specific floors. It uses up to ten older samples within a 30-sample historical window. Ranking uses maximum sustained deviation per service and exposes supporting observation IDs. Standard library statistics suffice at this scale.

API responses expose only telemetry and diagnosis. Evaluation labels are a separate file namespace used solely by evaluator-owned code; local OS users with filesystem access can read both stores. The Phase 1 design assumes trusted local execution.

## Phase 2 boundary

Prometheus, OpenTelemetry and Kubernetes event collectors should translate their inputs into the existing typed contracts and call ingestion.ingest. Preserve original event timestamps, actual arrival times, source-specific provenance, units and stable observation identities. Replay, API and investigation continue consuming the same interfaces. No collector or Kubernetes infrastructure is implemented yet.


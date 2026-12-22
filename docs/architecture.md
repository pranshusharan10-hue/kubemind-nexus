# Architecture

KubeMind Nexus is a modular monolith with separate ingestion, indexed storage, replay, investigation, evaluation and API layers.

```mermaid
flowchart TD
    S[Synthetic generator] --> I[Ingestion]
    T[Bounded traffic] --> G1[Gateway]
    G1 --> C1[Checkout]
    C1 --> P1[Payment]
    C1 --> I1[Inventory]
    G1 & C1 & P1 & I1 --> P[Prometheus]
    G1 & C1 & P1 & I1 --> O[OTel Collector]
    O --> B[Bounded trace receiver]
    K[Kubernetes read-only API] --> RC[Real telemetry recorder]
    P & B --> RC
    RC --> I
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

## Phase 2 local integration

The dedicated kind cluster runs a single application image in four independently deployed roles. Gateway forwards checkout requests over Kubernetes DNS, and Checkout invokes Inventory and fictional Payment. Prometheus scrapes low-cardinality HTTP and process metrics. The OpenTelemetry SDK creates server and client spans with W3C propagation; Collector forwards OTLP JSON batches to a bounded in-memory trace receiver. A token-scoped reader polls namespaced Kubernetes workloads and retained events.

The recorder polls all three sources concurrently, applies bounded retries, normalizes into version-1 contracts, preserves earliest observed-at time for duplicates, and records source completeness and collection failures. A local_kubernetes run permits only the three real observation sources. Existing synthetic runs and their serialized forms remain compatible. Run-level final recording summaries are deliberately unavailable in replay snapshots. The real baseline uses process CPU cores and RSS rather than interpreting them as container-limit CPU or memory. It uses P95 for latency and records P50/P99 and cumulative histogram buckets as additional evidence.

Storage remains the same SQLite index and immutable gzip JSONL batches; trace receiver memory is only a bounded transport buffer. No real telemetry is substituted with synthetic values. Local administrator access is required only for lab setup, verified temporary tunnels and minting short-lived reader credentials. Kubernetes reading uses a scoped ServiceAccount with no secrets, exec, write or cluster-wide resource access.

See docs/kubernetes.md for configuration, query semantics, operating procedures and limitations. Phase 3 adds a serialized experiment controller that orchestrates verified loopback-only workload controls, reversible application rollout journals, traffic windows and the existing real recorder. Workload instrumentation sees only ordinary server/client spans and metrics. The controller writes atomic, versioned evaluator checkpoints under data/experiments/v1 with confirmed intervention timing, independent seeds, recovery and validation evidence. The investigator reads data exclusively through Replay. A fixed-horizon evaluator compares severity and earliest sustained-onset ranks independently using valid real runs; grouped splits retain entire independent cases, with separate evaluator-only development and test labels. See docs/experiments.md.

## Phase 4 advanced investigation

`intelligence/` consumes historical Replay snapshots and owns typed graph, feature and diagnosis contracts. Dynamic trace lineage reconstructs caller/callee edges; windowed metric and exclusive-time features feed weighted evidence ranking and optional JSON model inference. It has no dependency on the evaluator. `analysis/` reads retained experiment groups, attaches labels after feature extraction, fits eligible CPU-only models, freezes development selection, compares methods, runs independent trace retention and feature ablations, and produces resumable reports. Evaluator files remain below ignored `data/analysis/v1`. Existing API paths remain compatible, and the graph, feature, localization, comparison and retention endpoints provide the Phase 5 contracts. See [intelligence.md](intelligence.md) for algorithms, measurements, commands and constraints.

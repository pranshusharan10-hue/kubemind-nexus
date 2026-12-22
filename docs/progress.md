# Development progress

## Phase 1 — complete

Verified on Windows with Python 3.12.2 in the project-local .venv and uv.lock. All development dependencies installed successfully.

| Verification | Result |
| --- | --- |
| Ruff | All checks passed |
| Pytest | 13 passed, one dependency deprecation warning |
| Default CLI demo | Earlier healthy; later suspected anomaly, inventory ranked first |
| SQLite reopen, bundle roundtrip and idempotent imports | Passed regression tests |
| Dual-time replay, backward seek, late arrivals and future-data isolation | Passed regression tests |
| Evaluator label isolation | Passed regression tests |
| Live localhost API smoke test | HTTP 200 for health, Swagger, OpenAPI, run list and investigation (temporary port 8765) |
| Original presentation | Ignored by Git; no tracked presentation files |

The deterministic scenario regression tests produced the following default-seed outcomes at 00:09:50 UTC on January 1, 2025.

| Scenario | Investigation status | Highest suspect |
| --- | --- | --- |
| Healthy | Healthy | None |
| Inventory latency | Suspected anomaly | Inventory |
| CPU saturation | Suspected anomaly | Payment |
| Memory growth | Suspected anomaly | Inventory |
| Missing telemetry | Missing telemetry | None |
| Traffic burst | Healthy | None |

All six had healthy investigations at 00:02:30 UTC. These are synthetic scenario checks, not performance benchmarks.

## Implementation map

- `src/kubemind_nexus/models.py`: telemetry and run contracts.
- `storage.py`, `ingestion.py`: SQLite index and compressed bundles.
- `simulation.py`, `evaluation.py`: deterministic generator and isolated labels.
- `replay.py`, `anomaly.py`, `investigation.py`: historical evidence and statistical baseline.
- `api.py`, `cli.py`, `config.py`: local interfaces and configuration.
- `tests/test_phase1.py`: regression suite, including end-to-end CLI and API.
- `.github/workflows/ci.yml`: Linux CI lint and tests, configured but not executed on GitHub.

Run `uv run kubemind demo`, `uv run kubemind serve`, `uv run ruff check .`, and `uv run pytest`.

## Known limitations

The rolling statistical baseline may adapt to long sustained faults. It has no causal inference or learned ranking. Missing telemetry is detected using expected cadence and known services. Synthetic traces are representative, not an exhaustive request stream. Local storage is single-machine and assumes trusted local access; files are integrity checked, not cryptographically authenticated. Orphan batch files may remain after abrupt termination. The live API smoke server was stopped after verification. Linux portability is configured in CI and has not yet been verified on a runner.

## Phase 2 — complete (live local verification)

Implemented the dedicated kind cluster and four individually deployed, instrumented e-commerce services. The lab CLI manages a pinned workload image, Prometheus, OpenTelemetry Collector and the bounded trace receiver. Three source adapters normalize genuine telemetry into the existing store. Run metadata records source counts and collection quality, and replay hides final recording summaries. Process CPU/RSS use a separate statistical baseline measurement set. Phase 1 remains offline-compatible.

### Environment and observed infrastructure

Verified December 22, 2026 on Windows using project Python 3.12.2, Docker Desktop 4.102.0 (Linux engine/client 29.10.1), kind v0.33.0 (official Windows binary checksum verified), kubectl v1.36.1, Kubernetes v1.36.4. Docker reported 16 CPUs, 7.46 GiB memory and approximately 118.93 GiB free host disk at preflight. A post-capture idle node resource sample was 1.098 GiB memory and 25.87% Docker CPU (one instantaneous sample).

All seven deployments were 1/1 ready after initial and repeat initialization: gateway, checkout, inventory, payment, prometheus, collector and trace-store. Prometheus v3.5.0 scraped all four application services. OpenTelemetry Collector v0.123.0 and the trace receiver were reachable. The read-only account could list pods and was denied secrets, pod exec, pod deletion and node listing.

### Actual local captures

The normal capture and subsequent burst capture were both complete with no source issues or failed polls. Counts exclude warm-up traffic and refer to the corresponding persisted run.

| Result | Normal | Burst |
| --- | ---: | ---: |
| Run ID | 9a30f4b6-53ed-4d06-b385-a5d1bb33a2c7 | 4f4d0f16-f27d-4f06-9149-620461cce5a8 |
| Configured traffic duration | 75 s | 50 s |
| Recording elapsed including trace drain | 80.408 s | 55.440 s |
| Warm-up requests (all successful) | 74 | 86 |
| Total recorded-window requests | 369 | 287 |
| Successful / failed | 369 / 0 | 287 / 0 |
| Throughput (requests/s) | 4.914 | 5.736 |
| Median / P95 / P99 (ms) | 31 / 47 / 47 | 31 / 47 / 49.1 |
| Metric observations (including restart counts) | 768 | 1,672 |
| Complete traces | 369 | 287 |
| Span observations | 2,583 | 2,009 |
| Kubernetes service metadata observations | 64 | 44 |
| Kubernetes event observations | 28 | 44 |
| Total observations | 3,443 | 3,769 |
| Prometheus / OTel / Kubernetes observations | 704 / 2,583 / 156 | 1,628 / 2,009 / 132 |
| Source coverage | All four services, all three sources | All four services, all three sources |
| Final investigation | Healthy (evidence completeness 1.0) | Healthy (evidence completeness 1.0) |

The burst capture contains 572 genuine inbound request histogram bucket observations, as well as downstream histogram buckets. Normal replay snapshots at the midpoint and end contained 1,807 and 3,443 observations, both healthy. Burst snapshots contained 1,925 then 3,769 observations, with insufficient evidence at midpoint and healthy at end. Both captures demonstrated gateway→checkout, checkout→inventory and checkout→payment parent-child span relationships. Every recorded trace in these captures contained the required relationships.

The real burst bundle was exported, independently imported and reopened (3,769 observations); a repeat import inserted zero. Historical replay excluded observations after the requested arrival/event time. Actual localhost REST requests returned HTTP 200 for Swagger, OpenAPI, run list/info, service metadata, metrics, traces, events, replay, anomalies and investigation. An existing stored synthetic run (1,684 observations) reopened and re-ingested idempotently; the original synthetic demo reported early healthy and later inventory anomaly.

### Quality and operational checks

- Ruff: all checks passed.
- Full offline regression suite: 25 passed (13 Phase 1 tests and 12 Phase 2 tests); no warnings.
- Resolved the Phase 1 Starlette/AnyIO TestClient deprecation by using the existing HTTPX ASGI transport for equivalent API assertions, without a dependency upgrade or warning suppression.
- Repeat lab up verified safe reuse and readiness. Post-verification process inspection found zero project port-forward processes and no temporary reader kubeconfig.
- The dedicated lab is left running and idle; use lab down to safely remove it. Recorded data remains ignored and preserved.
- GitHub Actions offline CI remains configured; execution on a GitHub runner is pending.
- Final preflight found port 8000 unavailable. Port 8765 and dynamic lab loopback ports were available; use serve --port 8765 if needed.

### Files and commands

- lab/kind.yaml, lab/workloads.json, lab/Dockerfile, lab/requirements.txt, lab/workload.py: local infrastructure and services.
- src/kubemind_nexus/lab/: infrastructure ownership, traffic, source adapters, recorder, CLI and workflows.
- models.py, storage.py, replay.py, anomaly.py: backwards-compatible real telemetry integration.
- tests/test_lab.py: offline Phase 2 verification.
- docs/kubernetes.md: tools, setup, metrics, recording and troubleshooting.

Run doctor --lab, lab up, lab status, lab demo, lab capture, lab traffic, and lab down via the kubemind CLI. Run Ruff and pytest with the project-local environment.

### Known limits and exact Phase 3 starting point

Captures use process CPU/RSS rather than container-limit resource metrics. Histogram quantiles are bucket estimates; counter rates require scrapes and positive request counts. Kubernetes events are retained only while available from the API, and arbitrary event messages are reduced to safe reason/resource summaries. The trace receiver is a bounded transport buffer; only recorded bundles survive restart. The statistical baseline is experimental and can remain insufficient at early replay times. This is a trusted local lab without production authentication, distributed storage, or long-term benchmarks.

Phase 3 begins with a separate controlled experiment and fault-injection controller in the verified project lab. Reuse the four service workloads, capture/traffic workflow and real-source contracts; record independently isolated evaluator ground truth and reproducible experiment parameters. Preserve the normal, burst and synthetic baselines. Do not expose injection labels or future observations to investigation. That starting point has now been implemented as described below.
## Phase 3 — complete (live smoke and bounded mechanism verification)

The existing cluster was reused. One changed application image was built and deployed; all seven workloads became ready. The controller uses isolated loopback fault controls, a process-lifetime SQLite lock, rollback journals for actual Kubernetes revisions, independent evaluator checkpoints, three concurrent telemetry sources, bounded traffic and predeclared quality checks. No synthetic observations are substituted. Existing real/synthetic runs remain intact.

### Three genuine smoke recordings

All cases valid, 3/3 attempted and completed, 0 invalid, 0 pending. Measurements below derive from the stored genuine server spans and recorder data. Warm-up traffic is excluded from the request counts.

| Result | Inventory latency | Payment errors | Healthy steady |
| --- | ---: | ---: | ---: |
| Run ID | a3e798e5-8657-40e2-895a-3c7ecf6b7d7b | 3324fe8c-d1f0-4c94-a854-9041168485ae | 0f5ea73b-ade9-45f6-a28b-b501e903a1d1 |
| Intensity | 350 ms | 35% probability | None |
| Baseline/incident/recovery HTTP requests | 246/192/197 | 197/148/197 | 197/148/197 |
| Incident HTTP failures | 0 | 54 | 0 |
| Target baseline/incident/recovery median ms | 1.845/352.840/1.848 | 1.769/1.563/1.800 | 22.248/23.683/24.479 (gateway) |
| Target incident error rate | 0% | 36.49% | 0% |
| Gateway median baseline/incident/recovery ms | 47/391/47 | 47/47/47 | 46/46.5/47 |
| Metric observations | 5,168 | 4,408 | 4,104 |
| Spans | 4,445 | 3,794 | 3,794 |
| Workload metadata | 136 | 116 | 108 |
| Events | 60 | 60 | 60 |
| Total observations | 9,809 | 8,378 | 8,066 |
| Compressed bundle bytes | 518,558 | 444,432 | 431,129 |
| Elapsed per case (s) | 196.4 | 170.7 | 160.1 |
| Recovery verified | Yes | Yes | Yes |

The three recordings contain 1,719 gateway requests (1,665 successful, 54 failed), 12,033 spans and 26,253 observations. All three source sets are complete. Existing Phase 1 and Phase 2 datasets were preserved. A replay at each baseline cutoff excluded future event and arrival timestamps and while replaying hid final recording summaries. An actual latency bundle was exported and independently re-imported idempotently; all three real exports were inspected for intervention labels, configuration hashes, schedule details and control routes. No such labels were present. Independently rerunning data quality validation reproduced three valid statuses.

### Blinded baseline evaluation (development, two faulty cases and one healthy control)

| Method | Top-1 | Top-3 | MRR | Detection coverage | Abstentions |
| --- | --- | --- | --- | --- | --- |
| Max sustained severity | 1/2 (50%) | 2/2 | 0.75 | 2/2 | 0/2 |
| Earliest sustained onset | 0/2 | 2/2 | 0.333 | 2/2 | 0/2 |

Severity ranked inventory, checkout, gateway on inventory latency; on payment errors it ranked checkout, payment, gateway. Earliest ranked checkout, gateway, inventory and checkout, gateway, payment respectively. Incorrect Top-1s are retained as experimental results. Healthy control had no alerts over 65.07 seconds monitored at the fixed horizon. First sustained detection after injection was 23.92 s for latency and 19.04 s for errors (mean 21.48 s). Measured mean ranking execution latency was 12.5 ms for severity and 227.4 ms for earliest in one evaluation pass. Do not generalize from two faulty samples. JSON and Markdown reports and split/label manifests are saved in the ignored evaluator directory.

### Full schedule and testing

The full dry-run generated 72 unique cases, 60 faulty and 12 healthy. Default estimate 14,490 seconds (about 4 h 2 min); actual three smoke cases totaled approximately 527 seconds without initial readiness checks. Compressed export sizes averaged 464,706 bytes (about 32 MiB projected for 72 similar exports); plan budgets 144 MiB compressed plus SQLite indexing and variable run volume. Recorder preflight requires 5 GiB available disk. The complete matrix has not been executed.

Ruff passed. Full offline test suite: 40 passed (25 prior tests + 15 new experiment tests), no warnings. The smoke profile was independently persisted and validated. Use experiments resume for completed-case skip and interrupted-case checkpoint recovery. No GitHub Actions runner was invoked locally.

Implementation map: lab/faults.py and lab/workload.py provide bounded mechanisms; src/kubemind_nexus/experiments/ contains plan, control, checkpoint, runner, quality, report and CLI layers. The recorder accepts externally coordinated start/finish signals. See docs/experiments.md for commands, safety, timing overrides, retention and evaluation methodology.

### Phase 4 preparation

Generate the full matrix independently with experiments run --profile full; validate and inspect quality distributions before model development. Keep the existing run-level stratified splits and separate evaluator label files. Compare graph/ML methods against severity and earliest-onset on development only, then explicitly evaluate held-out test data. Preserve dual-time replay, real/synthetic provenance, invalid-case exclusion and missed detection credit. No Phase 4 graph or learning functionality has been implemented.
### Additional bounded live mechanism checks

These checks exercised actual Kubernetes workloads after completing the three dataset cases; they are not additional valid dataset cases or benchmark samples.

| Mechanism | Actual observed evidence |
| --- | --- |
| CPU | Checkout completed 76/76 requests; the control acknowledged 76 applications of 30 ms CPU work, actual process CPU counter increased by 3.68 seconds during the check, and automatic 14-second expiry left control inactive. |
| Memory | Inventory allocated 16 MiB; Prometheus RSS was 64,667,648 bytes before, 80,396,288 during, and 64,667,648 after cancellation. All 69 requests succeeded; allocation returned to zero. |
| Faulty revision | Payment rolled from Kubernetes revision 3 to 4, then restored configuration in revision 5. Gateway median latency measured 46 ms before, 297 ms during, 47 ms after. All 90 requests succeeded. |

All five fault families received real Kubernetes verification: latency and errors through end-to-end quality-validated datasets, CPU/memory/revision through short separate live checks. The remaining healthy controls and combined distractor are implemented in the planned pilot/full profiles; they have not been run as Phase 3 dataset cases. Actual live mechanism evidence is retained in ignored data/experiments/v1/mechanism-checks.json. All three control states were inactive with zero retained allocation and all lab workloads ready after the checks. The full research profile remains deliberately pending.
Final independent resume verification skipped all three completed cases: the store remained at eight total runs, with three valid smoke attempts. Doctor reported all seven deployments ready, 115.11 GiB host disk free, and process inspection showed zero matching port-forwards and zero rollback journals. Git check-ignore verified the reference deck, data/experiments, lab kubeconfig/lock and tool exclusions; no protected paths were tracked.

Final persisted count: 1,719 unique real traces. The SQLite index occupied 19,054,592 bytes for 38,517 observations across existing runs. Extrapolating observed smoke volume and index bytes per row gives approximately 297 MiB of SQLite index for the 72-case dataset, plus approximately 32 MiB of compressed telemetry (329 MiB combined). Allow at least 0.5 GiB for variable volume/index overhead; the controller still requires 5 GiB free for safety.

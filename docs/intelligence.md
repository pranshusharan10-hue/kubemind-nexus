# Phase 4 investigation and offline evaluation

The intelligence layer works with existing version-1 recordings and deterministic synthetic fixtures. Analysis is offline and never starts the lab. Final research results are pending the completed and validated 72-case matrix after Phases 4–6.

## Historical evidence and graph

All calculations use a timezone-aware UTC replay timestamp T. Both `event_time` and `observed_at` must be at most T. The default history is 120 seconds, recent window 20 seconds (extended to fit three nominal samples), and active graph window 45 seconds. The analysis layer discards final recording-quality metadata, deduplicates observation identities and uses actual sample buckets rather than filling gaps. Process CPU in cores and RSS in bytes are used for Kubernetes runs; legacy synthetic CPU fraction and memory bytes remain supported. Raw cumulative request counters are differentiated only over valid intervals; resets are recorded and discontinuities excluded.

Edges are reconstructed from trace and span IDs. A cross-service server span with a client parent represents one call; the client duration covers observed dependency waiting time. Legacy direct cross-service parent links are supported. Unmatched client spans with a known peer create lower-quality edges. Multiple calls and retries remain separate, duplicate identities are collapsed, conflicting spans lower quality, and old edges expire. Observed disconnected services remain candidates. The graph describes caller-to-callee calls; symptom propagation traverses reverse paths without revisiting services. Edges expose call counts, errors, median milliseconds, latency deviation, latest observation, paired support and evidence IDs.

Exclusive processing milliseconds = parent duration minus the union of contained outgoing call intervals. Overlapping calls are subtracted once. Missing ancestry, conflicting trace identities and child intervals outside the parent produce unavailable or uncertain estimates. A structurally connected trace can still have an entirely unrecorded branch. Errors on an outbound call are evidence of downstream symptoms; server errors without observed failing dependencies support a local origin. These are observational estimates subject to clock, instrumentation and asynchronous-call limitations.

## Ranking and uncertainty

For each metric or trace signal, the history uses the median m and median absolute deviation MAD. The sustained positive deviation is the minimum across the last three eligible recent buckets of `(x-m)/max(5*1.4826*MAD, 0.15*abs(m), measurement_floor)`, clipped below at zero. Throughput drop uses the reversed difference. At least five historical buckets and three timely recent buckets are required by default. Trace request quantities are aggregated per time bucket. Missing scores remain null in features. The graph score normalizes observed deviations by `min(1, deviation/4)`; explicit feature availability contributes to evidence completeness.

`intelligence/ranking.py` contains fixed version-1 weights. Local resource (1.10), symptom severity (0.55), exclusive processing (1.10) and local error (1.30) increase origin evidence. Downstream error (-0.65) and waiting increase (-0.50) reduce it. Incoming latency (0.30), caller impact (0.25), affected ancestors (0.25) and path consistency (0.35) are multiplied by the maximum normalized local resource, processing or error signal. Temporal precedence (0.20) and deployment changes (0.15) are gated by local or symptom strength. Evidence quality is 0.60 metric availability + 0.25 trace availability/completeness + 0.15 graph support; the score subtracts 0.15 times its missing fraction. Unavailable components contribute no evidence to this sum. Ablations disable specified terms and adjust completeness weights accordingly.

Candidates sort by descending score then service ID. A sustained anomaly (deviation >=1) establishes an incident. The default evidence minimum is 0.45, origin score minimum 0.35 and separation margin 0.12. Outputs distinguish healthy, suspected incident, ranked likely cause, insufficient evidence and ambiguous diagnosis. Tentative ranks are returned for observed incidents even when the algorithm abstains. Each suspect includes contributions, raw features, evidence IDs, contrary evidence, onset and most recent observation times, reverse propagation paths and read-only checks. Scores are relative evidence; causal proof and calibrated probability are unavailable.

## Supervised models and frozen evaluation

The evaluator attaches one binary root label per observed service candidate after the label-blind feature vector has been reconstructed. The 17 numeric features encode resource, symptom, trace timing/error, topology, onset, deployment, throughput/reset and availability evidence. A missing flag for each feature is appended. Service name, run ID, experiment family, intervention timing and control metadata are excluded from predictors. `features.json` is evaluator-only. Groups are complete retained experimental cases/runs; repeated horizons, retries, retention variants and duplicate imports cannot inflate independent counts. The existing split manifests are read without rewriting. Identical recording content across independent groups is rejected.

Fitting requires at least eight independent training runs, six positive fault runs, two healthy controls and variation across at least two roots and fault families. Logistic Regression uses C=1, balanced classes, median imputation and standard scaling. Random Forest uses 64 seeded trees, maximum depth four, minimum leaf size two, balanced subsamples and one CPU worker. Preprocessing fits training rows only, with equal total weight per independent run. Grouped stratified cross-validation within training estimates candidate ranking where at least two class groups per fold are possible. Fixture fitting is allowed only by an explicit test call, and fixture artifacts are rejected by production inference.

The optional hybrid combines half the logistic signal and half the graph score divided by four. Learned signals are uncalibrated. Model feature effects are changes in prediction when one feature and its missing flag are replaced by training medians; effects are nonadditive. Safe JSON artifacts store imputer, scaler, coefficients and bounded tree arrays, along with schema, source, scikit-learn version, seed, training IDs and configuration/table/split fingerprints. Artifact hashes and training reports must agree. Inference rejects incompatible artifacts and training-run reuse, returning a graph diagnosis with an explicit fallback reason.

The evaluator uses verified real-source recordings, one candidate universe per run (observed metric/service identities), the Phase 3 fixed horizon of onset +25 seconds capped by the real end, and five-second historical scans including the exact horizon. Only the evaluator sees intervention time. Existing Phase 3 statistical scores are preserved, with direct snapshot availability filtering and first-event ordering corrected. Comparison uses validation when available; otherwise it reports descriptive development results. Selection requires at least four validation faults and one healthy control, tests separation margins 0.06/0.12/0.18, maximizes all-fault Top-1, then admits MRR within 0.02 of best and prefers simpler methods and the default-nearest margin. The protocol and artifact are fingerprinted before explicit held-out evaluation. Held-out comparison requires a fully valid full-profile dataset and independent quality checks, and freezes selection and sampling seeds.

Top-1/2/3 and MRR count missed roots and abstentions as zero; diagnosis coverage and conditional accuracy use answered cases. Anomaly detection and delay use actual post-onset alerts across historical scans, including transient incidents. An independent healthy-hour denominator measures false alert episodes. Group breakdowns cover fault family, root and traffic. Paired differences use the same independent incidents; bootstrap intervals require at least ten faulty pairs. Wall time and peak Python allocations exclude snapshot retrieval; graph-method peaks conservatively sum separate shared feature and ranking peaks. Retention hashes seed + trace ID to preserve whole, nested subsets at 100%, 25%, 5%. Metrics and events remain available, and each condition reconstructs its own graph and features. Trace bytes are serialized observation bytes; total size is a compressed replay bundle. Collection-side resource savings require independent measurement.

## Current verified development data

Seven independent real development recordings passed the existing validity assessor (six faults, one healthy). Smoke has 3/3 valid, pilot 2/10 valid and full 2/72 valid. The full profile has three attempted cases, four total attempts, 69 untouched cases and 70 remaining including the interrupted case. There are seven valid training groups, zero validation and zero held-out groups; full planned split is 44/14/14. Development families are latency (2), errors, CPU, revision, memory and steady control (1 each); targets Checkout, Inventory and Payment (2 each), plus one control; five normal and two burst traffic runs. The two historic recovery failures and interrupted attempt are excluded. ML fitting is deferred because the independent-run and healthy-control minimums are unmet.

| Method | Top-1 | Top-2 | Top-3 | MRR | Diagnosis coverage | Anomaly coverage |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Maximum severity | 3/6 | 5/6 | 5/6 | .667 | 5/6 | 6/6 |
| Earliest onset | 3/6 | 3/6 | 5/6 | .611 | 6/6 | 6/6 |
| Graph | 5/6 | 5/6 | 5/6 | .833 | 5/6 | 6/6 |

No healthy alerts were observed in the single healthy control. The transient Checkout memory incident was detected at 10.96 seconds by the graph method, with no sustained anomaly at the evaluation horizon. This is a missed diagnosis. Historical Payment returned 503 and Checkout returned 502 downstream of the failing Payment call; severity put Checkout first, while graph ranks Payment first by local origin and contrary dependency evidence. These descriptive measurements support graph as the current demonstration default. Zero independent validation groups prevent formal selection.

| Retention (seed 42) | Traces | Serialized trace bytes | Compressed bundle bytes | Top-1 | MRR | Changed diagnoses |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 100% | 2,339 | 11,296,793 | 1,794,379 | 5/6 | .833 | 0 |
| 25% | 604 | 2,919,647 | 938,850 | 5/6 | .833 | 0 |
| 5% | 120 | 580,493 | 670,337 | 3/6 | .500 | 2 |

Removing graph, temporal or deployment score terms individually retained 5/6 Top-1 in this small sample. Removing exclusive processing and waiting terms yielded 3/6, metrics-only 1/6. Therefore this sample cannot isolate an independent causal benefit of topology or temporal weighting. Preliminary severity/earliest/graph mean first anomaly delay was 17.74/17.74/15.24 seconds; P95 analysis latency with allocation instrumentation was 253/4557/1231 ms; peak Python allocation estimates were 834,039/1,232,781/1,045,582 bytes. At 25% and 5% retention, serialized trace storage fell 74.16% and 94.86%, compressed bundle storage fell 47.68% and 62.64%, and Top-1 changed by 0 and -33.33 percentage points. Full component-level evidence, timing, memory, grouped metrics and charts are in ignored `data/analysis/v1/available-42/`.

Comparability: the same independent retained runs and fixed horizon support paired comparisons. Older recordings predate the Phase 3.1 rollout stabilization gate; future captures include transition/stabilization windows, stronger readiness verification and fresh recovery observations. Original status and timing metadata remain intact. Phase 4 uses versioned feature/score semantics, explicit coverage and dual-time checks. Treat comparisons between capture versions as potentially affected by differences in capture/recovery windows and source availability.

## Windows execution

From the repository root, current offline verification and the genuine Payment replay are available immediately:

```powershell
& .venv/Scripts/kubemind.exe analysis pipeline --profile available --seed 42
$run = '3324fe8c-d1f0-4c94-a854-9041168485ae'
$at = '2026-12-22T09:48:02.763369+00:00'
& .venv/Scripts/kubemind.exe analysis investigate $run --at $at --method graph
& .venv/Scripts/kubemind.exe analysis compare $run --at $at
& .venv/Scripts/kubemind.exe analysis retention $run --at $at --sampling-seed 42
```

After engineering Phases 4–6 are complete, follow the lab setup and ownership checks in [kubernetes.md](kubernetes.md). Execute the saved full research schedule and validate it, then run the consolidated resumable offline pipeline:

```powershell
& .venv/Scripts/kubemind.exe experiments resume --profile full --seed 42 --retry-failed
& .venv/Scripts/kubemind.exe experiments validate --profile full --seed 42
& .venv/Scripts/kubemind.exe analysis pipeline --profile full --seed 42 --final
```

Standalone analysis stages, in order, are also available:

```powershell
& .venv/Scripts/kubemind.exe analysis audit --profile full --seed 42
& .venv/Scripts/kubemind.exe analysis prepare --profile full --seed 42
& .venv/Scripts/kubemind.exe analysis train --profile full --seed 42
& .venv/Scripts/kubemind.exe analysis benchmark --profile full --seed 42
& .venv/Scripts/kubemind.exe analysis sampling --profile full --seed 42
& .venv/Scripts/kubemind.exe analysis ablation --profile full --seed 42
& .venv/Scripts/kubemind.exe analysis report --profile full --seed 42
& .venv/Scripts/kubemind.exe analysis final --profile full --seed 42
& .venv/Scripts/kubemind.exe analysis sampling --profile full --seed 42 --split test
& .venv/Scripts/kubemind.exe analysis ablation --profile full --seed 42 --split test
& .venv/Scripts/kubemind.exe analysis report --profile full --seed 42 --split test
```

Repeated `--sampling-seed` options allow multiple whole-trace draws; use the same seeds in benchmark/pipeline before final evaluation. The pipeline saves a digest of each completed output and resumes missing/changed stages; a changed causal input or configuration invalidates the development cache. Analysis artifacts live in `data/analysis/v1/<profile>-<seed>/` and are excluded from Git. Final reports use the `final-` filename prefix. Keep the entire evaluator directory private.

## Phase 5 contracts

Start the existing API with `& .venv/Scripts/kubemind.exe serve`. All new GET endpoints are under `/api/v1/runs/{run_id}` and take timezone-aware `at`, optional `window_seconds` and `recent_seconds`. FastAPI OpenAPI exposes versioned response schemas.

| Suffix | Response |
| --- | --- |
| `/graph` | timestamp, nodes, directed edges, quality and trace counts |
| `/features` | candidate numeric values, nulls, raw signal history/recent medians and evidence IDs |
| `/localization` | requested/effective method, fallback, status, detection, answer, ranked suspect explanations |
| `/localization/compare` | per-method diagnoses including model fallback |
| `/localization/retention` | 100/25/5% independent diagnoses and sizes with `sampling_seed` |

Method options are `auto`, `severity`, `earliest`, `graph`, `logistic`, `forest`, `hybrid`; model lookup uses `model_profile` and `model_seed` (full/42 by default). Existing Phase 1–3 routes continue to work. Use the genuine run/timestamp above or explicitly synthetic deterministic fixtures for frontend development, including missing-evidence and healthy states. A missing trained artifact is represented by `fallback_reason` and `method=graph`, so the frontend can proceed before final fitting.

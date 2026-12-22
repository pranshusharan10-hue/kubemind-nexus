# Controlled experiment and dataset guide

Phase 3 reuses the project-owned kind cluster, four instrumented workloads and Phase 2 recorder. Run commands from the repository root with the project Python 3.12 environment.

## Safety and mechanisms

The controller verifies kind node ownership, project kubeconfig, API context, namespace UID, ownership marker and allowlisted deployment identity before mutations. Only checkout, inventory and payment may be targeted. Business traffic still goes through Gateway. A separate HTTP control listener binds **pod loopback** port 8081 in the three demonstration services. It is absent from Gateway, Kubernetes Services, Prometheus and trace instrumentation. The controller accesses it through verified temporary deployment forwards. No arbitrary shell commands or external destinations are accepted.

| Family | Mechanism and bounds |
| --- | --- |
| Latency | Async application delay, 10–350 ms, seeded affected-request fraction |
| Errors | Generic HTTP 503 on seeded selected requests, 1–60% failure probability |
| CPU | Additional computation capped at 1–30 ms thread CPU time per selected request, existing CPU limit |
| Memory | Gradual allocation of touched 1 MiB anonymous mappings, 4–24 MiB cap, explicitly closed at cancellation/expiry |
| Revision | Actual Kubernetes rolling deployment of an alternate bounded 250 ms application variant; prior env restored using ownership-checked rollback journal |

Application interventions expire within 120 seconds, even if the controller vanishes. The revision variant expires after 120 seconds using an absolute deadline. The loopback server is inactive by default and automatically releases memory. A harmless revision uses a performance-neutral variant. The distractor pairs a payment rollout with inventory latency. Steady, burst, rollout and normal variation controls remain evaluator-labelled negative controls.

A SQLite exclusive lock under ignored .lab/ guards experiment operations and automatically releases when the process exits, including termination. The persistent lock database file is normal; its presence alone is never proof of an active controller. Acquisition retries transient SQLite contention for two seconds. Busy/locked results are distinguished from filesystem/SQLite open or transaction errors. Keep the lock file intact; process identity and the OS-held lock matter more than a PID or file timestamp. Rollout journals capture the pre-intervention pod-template fingerprint, deployment UID and revision before mutation. Rollout/rollback waits retry bounded readiness checks and verify the observed generation and replica availability. Rollback removes only the recorded variant values and verifies the restored template before removing the journal. On resume, the controller reconciles journals and clears temporary interventions before verifying readiness; it refuses ownership or unrelated configuration changes. Never run manual lab up/down while experiments are active. Use Ctrl+C to stop the runner; then cleanup/resume. The cluster remains available.

## Profiles and commands

```powershell
& .venv/Scripts/kubemind.exe experiments doctor
& .venv/Scripts/kubemind.exe experiments plan --profile full
& .venv/Scripts/kubemind.exe experiments status --profile full --seed 42
& .venv/Scripts/kubemind.exe experiments validate --profile full --seed 42
& .venv/Scripts/kubemind.exe experiments report --profile full --seed 42
& .venv/Scripts/kubemind.exe experiments status --profile pilot --seed 42
& .venv/Scripts/kubemind.exe experiments cleanup
```

Smoke has three cases. Pilot has ten cases covering all five fault families, four controls and a separate distractor. Full contains 60 factorial fault cases (5 families × 3 targets × 2 traffic profiles × 2 repeats) plus 12 healthy controls. Full is randomized by default seed 42. Set --seed to create an independent schedule. The plan is deterministic, with independent workload seeds and varied allowed intensities and baseline/incident durations. Use --baseline-seconds, --incident-seconds and --recovery-seconds on plan/run to override bounded durations. Resume preserves prior configuration. Default full schedule estimates about 15,165 seconds (4 h 13 min) including one nominal stabilization gate per rollout case, excluding variable retries and infrastructure overhead, and 144 MiB compressed storage as a conservative planning allowance. Measured smoke data projects approximately 32 MiB of compressed telemetry and 297 MiB of SQLite indexes for 72 comparable cases. Budget at least 0.5 GiB for variable volume and index overhead.

Each case warms up, starts the recorder, measures 40–50 seconds baseline, 30–40 seconds intervention/control and 40 seconds recovery, with a five-second scrape interval and trace drain. Revision, harmless-rollout and distractor cases now verify rollback configuration, record five seconds of transition traffic separately, and require a clean 35-second stabilization window (30-second Prometheus rate window plus one five-second scrape). A second bounded stabilization attempt is allowed after two seconds of backoff. Each attempt checks zero failed traffic requests, gateway median latency within 100 ms of baseline, workload readiness and raw Prometheus request-counter scrape timestamps newer than the clean-window start plus 30 seconds. Scrapes must be healthy and no more than ten seconds old. Measured recovery begins only after the gate passes and still requires zero failed requests and independent phase telemetry verification. Transition failures and missing samples remain visible in the capture and evaluator diagnostics, and a partial recording stays limited even when recovery is independently verified. Rollback journals, probe timings and trace/metric evidence are persisted on failures.

Real traffic is bounded and each phase has its own deterministic seed. The controller logs progress and incrementally saves checkpoints before capture and after each phase. Cases with any retained valid attempt are skipped. Resume retries interrupted cases automatically; `--retry-failed` also retries invalid/limited cases, with a new opaque UUID and previous attempts retained. Explicit profile and seed selection targets the exact saved checkpoint; resume, status, validation and reporting reject missing checkpoints. Unqualified selection uses the saved latest profile/seed. `--retain-bundles` optionally preserves a separate exported compressed bundle for each attempt; underlying recordings always remain in the existing storage. The default records measured export size and removes only the temporary duplicate export.

Use this independent bounded diagnostic to reproduce the recorded Payment revision failure. The source checkpoint and latest pointer are untouched and the diagnostic recording is excluded from all research splits.

```powershell
& .venv/Scripts/kubemind.exe experiments diagnose-revision --profile full --seed 42 --run-id 5376c09c-c80e-4573-aa66-dca944a93456
```

### Deferred complete study

After engineering implementation of Phases 4, 5 and 6, run the following standalone commands. Existing recorded telemetry and deterministic fixtures support engineering in the meantime.

```powershell
& .venv/Scripts/kubemind.exe experiments resume --profile full --seed 42 --retry-failed
& .venv/Scripts/kubemind.exe experiments validate --profile full --seed 42
& .venv/Scripts/kubemind.exe experiments report --profile full --seed 42
```

Phase 4 provides independent offline PowerShell CLI entry points for dataset audit, features, model training, benchmarking, trace sampling, ablation, held-out evaluation and report generation. After complete dataset validation, `& .venv/Scripts/kubemind.exe analysis pipeline --profile full --seed 42 --final` runs the resumable workflow; individual commands and the frozen selection protocol are documented in [intelligence.md](intelligence.md). The existing `experiments report --profile full --seed 42 --split test` remains available for the Phase 3 baseline report. Final research results remain explicitly pending full dataset generation and validation.

## Dataset and quality

Investigator-visible records stay in the existing SQLite index and gzip batches, named by opaque identifiers. Evaluation-only version 1 checkpoints live in ignored data/experiments/v1/ with case configuration hashes, explicit experiment identifiers, independent seeds, expected affected edges, requested and confirmed start/end times, intervention acknowledgement/effect evidence, recovery and outcomes. Logs of progress and labels are for the experiment controller/evaluator. No intervention parameter, label, control traffic or schedule enters the telemetry contracts. Explicit deployment revisions and ordinary HTTP statuses are legitimate evidence. Local filesystem access is trusted; model development must consume only allowed run telemetry and authorized development labels.

Validity is independent of diagnosis. A case requires confirmed applied intervention (where applicable), recovered health, >=10 target server spans per baseline/incident/recovery window, >=7 baseline and >=4 incident/recovery CPU samples, complete baseline/recovery traces, complete recorder source coverage, consistent timestamps and integrity-checked reopened records. Baseline and recovery error rates must be <=2%, and recovery median latency within 100 ms of baseline. Fault impact thresholds: latency/revision +50 ms target median, errors +10 percentage points, CPU peak +0.02 cores, memory peak +8 MiB. Memory recovery RSS must return within 8 MiB; rollout metadata must show the changed revision. Healthy controls require incident errors <=2%. Invalid interventions, interrupted and limited telemetry cases remain in the checkpoint and are excluded from localization metrics. Missing events alone do not imply a failed Kubernetes stream.

The deterministic split groups complete independent cases and their retained valid run IDs, stratifies by family and aims for 60/20/20. The full matrix yields 44/14/14 planned cases; small smoke groups all remain development cases. Related windows and sampling variants inherit the run split. The split manifest contains opaque IDs and assignments; separate evaluator-only development and test label files contain the associated labels. Held-out evaluation is explicitly invoked with --split test; default reporting excludes held-out cases. Do not use held-out labels for tuning.

## Baselines

Both rank from the identical available replay snapshot, a maximum 120-second history, and a fixed evaluation horizon 25 seconds after confirmed intervention/control window start (capped at actual intervention end). Maximum severity uses the existing Phase 1 investigator. Earliest onset reconstructs successive five-second snapshots and the exact final horizon and ranks sustained anomalies by first observed detection, breaking ties by service ID. The evaluator alone selects horizon and computes localization and delay; ranking functions receive no label or intervention timestamp. Top-1/Top-3/MRR count abstentions/missed localization as zero and exclude invalid interventions.

Version 2 reports distinguish `anomaly_detected` and `anomaly_detection_coverage` (actual post-onset alerts anywhere through the horizon) from `diagnoses_available` and `diagnosis_coverage` (a nonempty ranking available at the horizon). Anomaly and diagnostic misses are counted separately. `mean_first_anomaly_detection_seconds` uses actual post-onset alerts only, including transient alerts followed by an abstention. The legacy fields `detected`, `detection_coverage` and `missed_incidents` continue to mean final diagnosis availability; `mean_first_detection_seconds` includes only diagnosed cases with measured post-onset alerts, with `timed_diagnoses` as the denominator. A missing alert does not contribute a fictitious time. Reports include profile/seed, included/held-out counts, abstentions, conditional accuracy, healthy alert episodes, execution latency and group breakdowns. JSON and Markdown live in the ignored evaluator directory. A partial development report is preliminary engineering evidence.

## Verification

Use the smoke profile for live integration and the ordinary offline pytest suite for regression. The full profile is intentionally an independent long-running command; it is not part of CI. Actual three valid smoke runs, separate CPU/memory/revision live checks, measured results and limitations are recorded in docs/progress.md. The full profile and additional negative/distractor controls remain pending dataset execution. The local lab should be idle and healthy after verification.


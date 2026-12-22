# Local Kubernetes lab

KubeMind Nexus runs a single-node kind cluster named `kubemind-nexus` with namespace `kubemind-lab`. It is intended for a trusted developer machine. Docker Desktop must be running Linux containers with at least two CPUs, 3 GiB of available memory and 5 GiB of free disk space. Python 3.12 and the project virtual environment are required.

## Tools on Windows

The lab prefers ignored `tools/` executables, then compatible tools on PATH. It uses kind v0.33.0 and the Kubernetes v1.36.4 node image pinned by digest in lab/kind.yaml. kubectl must be within one minor version of the node (v1.35–v1.37). Docker Desktop's bundled kubectl is suitable if compatible.

Download missing tools from official distributions and verify the published SHA-256 checksums before execution:

```powershell
New-Item -ItemType Directory -Force tools | Out-Null
$kindBase = 'https://github.com/kubernetes-sigs/kind/releases/download/v0.33.0'
Invoke-WebRequest -UseBasicParsing "$kindBase/kind-windows-amd64" -OutFile tools/kind.exe -TimeoutSec 90
Invoke-WebRequest -UseBasicParsing "$kindBase/kind-windows-amd64.sha256sum" -OutFile tools/kind.sha256sum -TimeoutSec 30
$expected = ((Get-Content tools/kind.sha256sum -Raw).Trim() -split '\s+')[0]
if ((Get-FileHash tools/kind.exe -Algorithm SHA256).Hash -ne $expected) { throw 'kind checksum mismatch' }

# Only if a compatible kubectl is missing.
$kubeBase = 'https://dl.k8s.io/release/v1.36.4/bin/windows/amd64'
Invoke-WebRequest -UseBasicParsing "$kubeBase/kubectl.exe" -OutFile tools/kubectl.exe -TimeoutSec 90
Invoke-WebRequest -UseBasicParsing "$kubeBase/kubectl.exe.sha256" -OutFile tools/kubectl.sha256 -TimeoutSec 30
if ((Get-FileHash tools/kubectl.exe -Algorithm SHA256).Hash -ne (Get-Content tools/kubectl.sha256 -Raw).Trim()) { throw 'kubectl checksum mismatch' }

& .venv/Scripts/kubemind.exe doctor --lab
```

Official references: [kind release and image digests](https://github.com/kubernetes-sigs/kind/releases/tag/v0.33.0), [kubectl installation](https://kubernetes.io/docs/tasks/tools/install-kubectl-windows/). On Linux use the corresponding official Linux architecture binary and checksum, mark the verified binary executable, and use `uv run kubemind` for commands.

## Operate the lab

Run from the project root. No cluster is created by the ordinary offline doctor.

```powershell
& .venv/Scripts/kubemind.exe lab up
& .venv/Scripts/kubemind.exe lab status
& .venv/Scripts/kubemind.exe lab traffic --duration 30 --rate 5 --profile normal
& .venv/Scripts/kubemind.exe lab demo --duration 90 --interval 5 --rate 5
& .venv/Scripts/kubemind.exe lab demo --duration 60 --profile burst
& .venv/Scripts/kubemind.exe lab capture --duration 90 --interval 5
& .venv/Scripts/kubemind.exe serve
& .venv/Scripts/kubemind.exe lab down
```

The demo includes 15 seconds of warm-up, simultaneous bounded traffic and recording, a short trace drain, reopening the database, two historical snapshots, and the existing statistical investigation. It returns a run UUID, source completeness, request statistics, observation counts and reconstructed dependencies. Use capture alone to record ambient or separately generated traffic. An idle workload can have undefined latency quantiles and error fractions; such data is absent and the capture may report partial status.

Lab operations use explicit kubeconfig, context and namespace. The ignored `.lab/` holds ownership metadata and the project kubeconfig. The namespace UID, random ownership marker, kind node ID, context and loopback API endpoint are verified before modification or deletion. Setup uses a local Docker endpoint and avoids the default Kubernetes configuration. The shared application image is built from lab/Dockerfile and loaded into the kind node. Repeated up reuses the cluster and skips unchanged builds and loads. Config and image changes update deployment templates. Port-forwards allocate temporary loopback ports and are stopped on exit. The lab down command removes the verified cluster while preserving data/, local tools and Docker images.

## Workloads and telemetry

Four independent workloads provide checkout, inventory reservation and fictional payment authorization over Kubernetes service DNS. Each runs the same small Python image with a role-specific endpoint, Prometheus instrumentation and real OpenTelemetry server/client spans. The traffic runner accepts no target URL and obtains a verified local Gateway forward. It limits rate, concurrency, count, duration and per-request timeouts.

Prometheus v3.5.0 scrapes each workload every five seconds. The collector v0.123.0 accepts OTLP/HTTP traces and forwards batched OTLP JSON to a bounded in-memory trace receiver. The recorder reads that receiver with a cursor and detects overflow/restarts. It records what it actually receives, including incomplete traces and late spans. The receiver holds 20,000 spans, discards older records, and resets on restart. Only the normalized recorded bundles survive a restart.

The Kubernetes reader has a namespaced ServiceAccount, Role and RoleBinding with get/list access to pods, services, events, deployments and replica sets. The local setup credential creates short-lived reader credentials and opens the local tunnels. The reader polls using its own temporary kubeconfig and cannot access secrets, exec, write workloads or list nodes. The temporary credential is removed on exit.

### Metric definitions

PromQL lives in `src/kubemind_nexus/lab/prometheus.py`. Actual scrape health gates selection; missing and non-finite values are omitted.

| Measurement | Meaning |
| --- | --- |
| Request count | Cumulative business request counter, resets on process restart |
| Throughput | Sum of request counter rates per service, 30 s window, requests/s |
| HTTP error rate | Rate of unsuccessful requests divided by positive total rate, fraction |
| Request duration histogram | Cumulative per-service bucket counts with upper bounds in seconds |
| Request latency | P95 derived from 30 s histogram bucket rates, milliseconds |
| P50/P99 | Other histogram quantiles, milliseconds |
| Process CPU time | Cumulative process CPU seconds |
| Process CPU consumption | Rate of CPU seconds, CPU cores |
| Process resident memory | Process RSS, bytes |
| In-flight requests | Gauge, count |
| Downstream duration/error | Aggregate outbound P95 and error fraction, plus cumulative histogram buckets |
| Container restarts | Kubernetes container restart counter, aggregated across service pods |

Prometheus `rate()` is applied before aggregation, correcting individual counter resets. Histogram quantiles aggregate rates by service and le; they are bucket estimates. Process CPU cores and RSS differ from synthetic CPU-limit utilization and container memory. The baseline uses process-specific floors on real runs and the original measurements for synthetic runs.

Span identifiers and parent references are preserved from OTLP. The receiver and converter retain only allowlisted attributes and fixed operation names. Kubernetes state includes pod UID, deployment, revision, readiness, phase, container state, replicas and resource requests/limits. Events are collected from core/v1 while retained by Kubernetes. Free-form event messages are replaced by safe resource/reason summaries. Requests contain fictional product/quantity only. No authorization headers, request payloads or personal information enter telemetry.

Recording arrival times use the host UTC clock when observations are retrieved; Prometheus evaluation times and Kubernetes event/span times retain their source semantics. Future or inconsistent source timestamps are rejected and recorded as source issues. A Kubernetes state observation uses the time at which the snapshot was obtained. Run-level completeness is available through run metadata, with no access to full-run summaries from earlier investigation snapshots.

## Troubleshooting

- Docker unavailable: start Docker Desktop in Linux container mode and run doctor --lab. Check disk space and Docker's CPU/memory availability.
- API port unavailable: doctor --lab reports port 8000 availability; start the API with serve --port 8765 or another free port.
- Tool missing: use the verified local installation above. No administrator privileges or PATH changes are needed.
- Ownership mismatch: inspect the project state and cluster identity before taking action. The CLI refuses a same-named cluster it cannot verify.
- Workload unavailable: use lab status. Inspect the project namespace with `kubectl --kubeconfig .lab/kubeconfig --context kind-kubemind-nexus -n kubemind-lab get pods` or logs of a named deployment.
- Missing traces: verify collector and trace-store readiness, allow SDK batching and the recorder drain interval, and check source issues. No synthetic substitution is performed.
- Empty/partial recording: run the demo or generate concurrent traffic; allow at least eight samples for the baseline. A partial or interrupted recording is retained and returns an unsuccessful CLI status.
- To verify local changes, run `kubemind lab up`, `kubemind lab status`, `kubemind lab demo --duration 75 --interval 5`, inspect the returned UUID through info/replay/investigate and the local API, then leave the lab idle or shut it down with lab down.

CI runs offline lint and tests. Live integration verification is explicit through the demo workflow. No Kubernetes cluster is required for the normal offline test suite.


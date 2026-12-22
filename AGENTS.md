# KubeMind Nexus engineering guide

- Use Python 3.12, the local .venv, src/kubemind_nexus, and uv.lock. Never use another project's environment.
- Keep a modular monolith. Check docs/progress.md and docs/roadmap.md before implementing a new phase.
- Use typed, versioned Pydantic contracts, explicit measurement units, timezone-aware UTC times, and explicit missing values. Never impute missing telemetry as zero.
- Keep evaluator labels in a separate evaluator store, inaccessible to investigation inputs, endpoints and exported telemetry. Use opaque run IDs. Replay must filter BOTH event_time and observed_at at the selected time.
- Maintain deterministic simulations, clearly marked synthetic. Keep statistical severity distinct from probability and causality.
- Preserve local-reference/ and its original presentation exactly. Exclude presentations, extract artifacts, credentials, data, caches and virtual environments from Git and Docker contexts. Never commit or push or change remotes on behalf of the owner.
- Use existing modules and focused regression tests. Run `uv run ruff check .` and `uv run pytest` (or direct .venv executables on Windows).
- No paid APIs, external LLMs, GPU or cloud dependencies. Keep dependencies lean. Phases 1–3 are complete after live smoke verification; Phase 4 starts only when requested.


- Run lab commands from the repository root. Use only the verified kind-kubemind-nexus context, kubemind-lab namespace and .lab/kubeconfig. Check node identity and the namespace ownership marker before changes. Never modify unrelated clusters or run global Docker cleanup.
- Keep tools/, .lab/, kubeconfigs, executables and telemetry ignored. Use checksum-verified official tool binaries. Use bounded local port-forwards, short-lived read-only collector credentials and graceful cleanup.
- Real runs use local_kubernetes run provenance and distinct Prometheus, OpenTelemetry and Kubernetes observation sources. Synthetic runs retain the existing offline pathway. Missing data stays missing; investigation receives individual historical observations, not final capture-quality summaries.
- Before altering the lab, consult docs/kubernetes.md. Keep ordinary pytest and CI offline; invoke the live demo explicitly for integration verification. Phase 3 fault injection must preserve independent evaluator ground truth.
- Phase 3 experiment operations are serialized with the project lab lock. Reconcile rollout journals and clear application interventions before running a new case. Never run lab up/down during an experiment. Keep control endpoints bound to pod loopback and unavailable to investigator telemetry.
- Preserve evaluator-only data/experiments/v1 checkpoints, configuration hashes and held-out labels. Reports must exclude invalid runs, use real-source evidence, count misses as zero, and keep test evaluation explicit. Execute only bounded verification cases during engineering. Defer the full 72-case matrix until engineering implementation of Phases 4–6 is complete. Phase 4 requires explicit user authorization. Subsequent engineering must work with existing recordings and deterministic fixtures, exposing standalone PowerShell-accessible CLI commands for later dataset generation, ML training, benchmarking and final evaluation. Final research results are pending complete validated dataset generation.

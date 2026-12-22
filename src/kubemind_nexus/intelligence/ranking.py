"""Transparent graph-aware scores with explicit evidence-based abstention."""
from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import Field

from ..models import Contract
from ..replay import Snapshot
from .features import Candidate, FeatureSet, build_features
from .window import AnalysisConfig

METHODS = ("severity", "earliest", "graph", "logistic", "forest", "hybrid")
ABLATIONS = ("full", "no_graph", "no_temporal", "no_deployment", "no_local_processing", "metrics_only")
WEIGHTS = {
    "local_resource": 1.10, "symptom": .55, "local_processing": 1.10, "local_error": 1.30,
    "downstream_error": -.65, "waiting_increase": -.50, "incoming_latency": .30,
    "caller_impact": .25, "affected_ancestors": .25, "path_consistency": .35,
    "temporal_precedence": .20, "deployment_change": .15,
}
GRAPH_FEATURES = {"incoming_latency", "caller_impact", "affected_ancestors",
                  "path_consistency", "temporal_precedence"}
TRACE_FEATURES = {"local_processing", "local_error", "downstream_error", "waiting_increase"}


class RankedSuspect(Contract):
    service: str
    position: int
    score: float
    anomaly_severity: float
    evidence_completeness: float
    contributions: dict[str, float]
    model_feature_effects: dict[str, float] = Field(default_factory=dict)
    features: dict[str, float | None]
    supporting_observation_ids: tuple[UUID, ...]
    contrary_observation_ids: tuple[UUID, ...]
    contrary_evidence: tuple[str, ...]
    onset: datetime | None
    latest_observation: datetime | None
    potentially_affected_services: tuple[str, ...]
    propagation_paths: tuple[tuple[str, ...], ...]
    diagnostic_checks: tuple[str, ...]


class Diagnosis(Contract):
    schema_version: int = 1
    timestamp: datetime
    method_requested: str
    method: str
    fallback_reason: str | None = None
    status: Literal["healthy", "suspected_incident", "ranked_likely_cause",
                    "insufficient_evidence", "ambiguous_diagnosis"]
    incident_detected: bool
    answered: bool
    eligible_services: tuple[str, ...]
    suspects: tuple[RankedSuspect, ...]
    evidence_completeness: float
    score_gap: float | None
    summary: str
    limitations: tuple[str, ...] = (
        "Scores express relative evidence, not calibrated probabilities or proven causality.",
        "Incomplete traces and rolling metric rates may conceal timing and origin.",
    )


def disabled_features(ablation):
    if ablation == "no_graph":
        return GRAPH_FEATURES
    if ablation == "no_temporal":
        return {"temporal_precedence"}
    if ablation == "no_deployment":
        return {"deployment_change"}
    if ablation == "no_local_processing":
        return {"local_processing", "waiting_increase"}
    if ablation == "metrics_only":
        return GRAPH_FEATURES | TRACE_FEATURES | {"deployment_change"}
    if ablation == "full":
        return set()
    raise ValueError("Unknown ablation")


def component_score(row: Candidate, ablation="full") -> tuple[float, dict[str, float], float, float]:
    disabled = disabled_features(ablation)
    values = row.values
    enabled = {key: (values.get(key) or 0.) for key in WEIGHTS if key not in disabled}
    local = max(enabled.get(key, 0.) for key in ("local_resource", "local_processing", "local_error"))
    symptom = enabled.get("symptom", 0.)
    contributions = {}
    for key, value in enabled.items():
        factor = (local if key in GRAPH_FEATURES-{"temporal_precedence"} else
                  max(local, symptom) if key in ("temporal_precedence", "deployment_change") else 1.)
        contributions[key] = WEIGHTS[key]*value*factor
    quality = {"metric_completeness": .6, "trace_completeness": .25, "graph_support": .15}
    if ablation in ("no_graph", "metrics_only"):
        quality.pop("graph_support")
    if ablation == "metrics_only":
        quality.pop("trace_completeness")
    completeness = sum((values.get(k) or 0.)*w for k, w in quality.items())/sum(quality.values())
    contributions["missing_evidence"] = -.15*(1-completeness)
    severity = max(((s.score or 0.) for key, s in row.signals.items()
                    if key not in disabled and key != "throughput_drop"), default=0.)
    return sum(contributions.values()), contributions, completeness, severity


def rank(features: FeatureSet, config: AnalysisConfig = AnalysisConfig(), *,
         ablation="full", method="graph", learned: dict[str, float] | None = None,
         model_effects: dict[str, dict[str, float]] | None = None,
         requested: str | None = None, fallback_reason: str | None = None,
         eligible_services: tuple[str, ...] | None = None) -> Diagnosis:
    if method not in ("graph", "logistic", "forest", "hybrid"):
        raise ValueError("Unsupported explainable ranker")
    disabled = disabled_features(ablation)
    scored = []
    for row in features.candidates:
        if eligible_services is not None and row.service not in eligible_services:
            continue
        score, contributions, completeness, severity = component_score(row, ablation)
        if method != "graph":
            if learned is None or row.service not in learned:
                raise ValueError("Learned candidate scores unavailable")
            probability = learned[row.service]
            if not 0 <= probability <= 1:
                raise ValueError("Invalid model score")
            # Fixed blend for evaluation. A learned signal is never called a
            # calibrated confidence; the incident gate still uses observed evidence.
            if method == "hybrid":
                # Scale heuristic score consistently, without across-candidate fitting.
                scale = .5/4
                contributions = {k: v*scale for k, v in contributions.items()}
                contributions["learned_signal"] = .5*probability
            else:
                contributions = {"learned_signal": probability}
            score = sum(contributions.values())
        scored.append((score, row, contributions, completeness, severity))
    scored.sort(key=lambda entry: (-entry[0], entry[1].service))
    eligible = eligible_services or tuple(sorted(row.service for row in features.candidates))
    incident = any(entry[4] >= 1 for entry in scored)
    coverage = sum(entry[3] for entry in scored)/len(eligible) if eligible else 0.
    suspects = []
    for position, (score, row, contributions, completeness, severity) in enumerate(scored, 1):
        contrary = []
        contrary_ids = []
        support = []
        for key, component in contributions.items():
            ids = row.supporting_ids.get(key, ())
            if component < 0 and key in ("downstream_error", "waiting_increase"):
                contrary.append("Observed downstream failures" if key == "downstream_error"
                                 else "Increased time waiting for dependencies")
                contrary_ids.extend(ids)
            elif component > 0:
                support.extend(ids)
        if method != "graph":
            support.extend(i for sig in row.signals.values() if (sig.score or 0) >= 1 for i in sig.evidence)
            if method != "hybrid":
                for key, description in (("downstream_error", "Observed downstream failures"),
                                         ("waiting_increase", "Increased time waiting for dependencies")):
                    if key not in disabled and (row.values.get(key) or 0) > 0:
                        contrary.append(description)
                        contrary_ids.extend(row.supporting_ids.get(key, ()))
        if completeness < config.minimum_evidence:
            contrary.append("Incomplete historical metric or trace support")
        paths = () if GRAPH_FEATURES <= disabled else row.propagation_paths
        suspects.append(RankedSuspect(
            service=row.service, position=position, score=score, anomaly_severity=severity,
            evidence_completeness=completeness, contributions=contributions,
            model_feature_effects=(model_effects or {}).get(row.service, {}),
            features={key: value for key, value in row.values.items() if key not in disabled},
            supporting_observation_ids=tuple(dict.fromkeys(support))[:48],
            contrary_observation_ids=tuple(dict.fromkeys(contrary_ids))[:24],
            contrary_evidence=tuple(contrary), onset=row.onset, latest_observation=row.latest,
            potentially_affected_services=tuple(sorted({p[-1] for p in paths})),
            propagation_paths=paths,
            diagnostic_checks=("Inspect recent service metrics and request spans.",
                               "Compare downstream request errors and workload readiness.",
                               "Review observed deployment metadata and trace timing."),
        ))
    top = suspects[0] if suspects else None
    gap = top.score-suspects[1].score if top and len(suspects) > 1 else None
    threshold = config.minimum_score if method == "graph" else config.minimum_score/4
    margin = config.ambiguity_margin if method == "graph" else config.ambiguity_margin/4
    answered = False
    if not incident:
        status = "healthy" if coverage >= config.minimum_evidence else "insufficient_evidence"
        message = "No sustained anomaly observed." if status == "healthy" else "Insufficient historical evidence."
    elif not top or top.evidence_completeness < config.minimum_evidence:
        status = "insufficient_evidence"
        message = "Sustained change observed; insufficient evidence to localize it."
    elif top.score < threshold:
        status = "suspected_incident"
        message = "Sustained change observed; origin evidence is weak."
    elif gap is not None and gap < margin:
        status = "ambiguous_diagnosis"
        message = f"Evidence is close between {top.service} and {suspects[1].service}."
    else:
        answered = True
        status = "ranked_likely_cause"
        message = f"{top.service} has the strongest available origin evidence."
    return Diagnosis(timestamp=features.timestamp, method_requested=requested or method,
                     method=method, fallback_reason=fallback_reason, status=status,
                     incident_detected=incident, answered=answered, eligible_services=eligible,
                     suspects=tuple(suspects) if incident else (), evidence_completeness=coverage,
                     score_gap=gap if incident else None, summary=message)


def analyze(snapshot: Snapshot, config: AnalysisConfig = AnalysisConfig(), *, ablation="full") -> Diagnosis:
    return rank(build_features(snapshot, config), config, ablation=ablation)


"""CPU-only supervised comparison; labels stay in this evaluator layer."""
from collections import Counter, defaultdict

import numpy as np
import sklearn
from sklearn.ensemble import RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.model_selection import StratifiedKFold
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler
from threadpoolctl import threadpool_limits

from ..config import NexusError
from ..experiments.checkpoint import load, save
from ..intelligence.features import FEATURES, FEATURE_SCHEMA
from ..intelligence.model_artifact import ModelArtifact, envelope, load_model, vector
from ..intelligence.window import AnalysisConfig
from .dataset import fingerprint


def verify_table(table, *, allow_fixture=False):
    if table.get("schema_version") != FEATURE_SCHEMA:
        raise ValueError("Feature table schema differs")
    if table.get("source") != "local_kubernetes" and not (
        allow_fixture and table.get("source") == "test_fixture"
    ):
        raise ValueError("Only recorded real datasets or explicit offline fixtures are eligible")
    if fingerprint({k: v for k, v in table.items() if k != "table_fingerprint"}) != table["table_fingerprint"]:
        raise ValueError("Feature table fingerprint mismatch")
    groups, runs, candidates = {}, {}, set()
    positives = Counter()
    for row in table["rows"]:
        group = row["group"]
        identity = (row["run_id"], row["split"], row["faulty"])
        if group in groups and groups[group] != identity:
            raise ValueError("One independent group spans multiple runs or partitions")
        groups[group] = identity
        if row["run_id"] in runs and runs[row["run_id"]] != group:
            raise ValueError("One run appears in multiple independent groups")
        runs[row["run_id"]] = group
        key = (group, row["service"])
        if key in candidates or row["label"] not in (0, 1):
            raise ValueError("Duplicate candidate or invalid target label")
        candidates.add(key)
        positives[group] += row["label"]
        if row["label"] and not row["faulty"]:
            raise ValueError("Healthy control has a root label")
        if row["split"] not in ("train", "validation", "test"):
            raise ValueError("Unknown candidate split")
        vector(row["values"])
    if any(n > 1 for n in positives.values()):
        raise ValueError("Group has multiple root labels")


def train_rows(table):
    return [row for row in table["rows"] if row["split"] == "train"]


def eligibility(rows):
    groups = {row["group"] for row in rows}
    positive = {row["group"] for row in rows if row["label"]}
    healthy = {row["group"] for row in rows if not row["faulty"]}
    targets = {row["service"] for row in rows if row["label"]}
    families = {row["family"] for row in rows if row["label"]}
    counts = {"independent_train_runs": len(groups), "positive_fault_runs": len(positive),
              "healthy_train_runs": len(healthy), "target_variation": len(targets),
              "fault_family_variation": len(families), "candidate_rows": len(rows)}
    reasons = []
    for key, minimum in (("independent_train_runs", 8), ("positive_fault_runs", 6),
                         ("healthy_train_runs", 2), ("target_variation", 2),
                         ("fault_family_variation", 2)):
        if counts[key] < minimum:
            reasons.append(f"{key}: {counts[key]} available; >= {minimum} required")
    return counts, reasons


def matrix(rows):
    return np.asarray([vector(row["values"]) for row in rows], dtype=float)


def fit_models(rows, seed):
    x, y = matrix(rows), np.asarray([row["label"] for row in rows])
    group_counts = Counter(row["group"] for row in rows)
    weights = np.asarray([len(rows)/len(group_counts)/group_counts[row["group"]] for row in rows])
    def imputer():
        return SimpleImputer(strategy="median", keep_empty_features=True)
    lr = Pipeline([("imputer", imputer()), ("scaler", StandardScaler()),
                   ("model", LogisticRegression(C=1., solver="liblinear", max_iter=500,
                                                class_weight="balanced", random_state=seed))])
    rf = Pipeline([("imputer", imputer()), ("model", RandomForestClassifier(
        n_estimators=64, max_depth=4, min_samples_leaf=2, max_features="sqrt",
        class_weight="balanced_subsample", random_state=seed, n_jobs=1))])
    with threadpool_limits(limits=1):
        for pipeline in (lr, rf):
            pipeline.fit(x, y, model__sample_weight=weights)
    return lr, rf


def serialize_models(table, rows, seed, lr, rf):
    model = lr.named_steps["model"]
    scaler = lr.named_steps["scaler"]
    trees = []
    for estimator in rf.named_steps["model"].estimators_:
        tree = estimator.tree_
        values = tree.value[:, 0, :]
        probabilities = values[:, 1]/values.sum(axis=1)
        trees.append({"left": tree.children_left.tolist(), "right": tree.children_right.tolist(),
                      "feature": tree.feature.tolist(), "threshold": tree.threshold.tolist(),
                      "probability": probabilities.tolist()})
    return ModelArtifact(
        features=FEATURES, source=table["source"], sklearn_version=sklearn.__version__,
        config_fingerprint=table["config_fingerprint"], split_fingerprint=table["split_fingerprint"],
        input_fingerprint=table["input_fingerprint"], table_fingerprint=table["table_fingerprint"],
        seed=seed, train_run_ids=tuple(sorted({row["run_id"] for row in rows})),
        logistic={"medians": lr.named_steps["imputer"].statistics_.tolist(),
                  "means": scaler.mean_.tolist(), "scales": scaler.scale_.tolist(),
                  "coefficients": model.coef_[0].tolist(), "intercept": float(model.intercept_[0])},
        forest={"medians": rf.named_steps["imputer"].statistics_.tolist(), "trees": trees},
    )


def grouped_cv(rows, seed):
    grouped = defaultdict(list)
    for row in rows:
        grouped[row["group"]].append(row)
    keys = sorted(grouped)
    labels = [int(grouped[key][0]["faulty"]) for key in keys]
    folds = min(3, sum(labels), len(labels)-sum(labels))
    results = {"logistic": [], "forest": []}
    if folds < 2:
        return {"folds": 0, "methods": {}, "reason": "Independent class groups insufficient"}
    for fit_indices, eval_indices in StratifiedKFold(
        n_splits=folds, shuffle=True, random_state=seed,
    ).split(keys, labels):
        train = [row for i in fit_indices for row in grouped[keys[i]]]
        models = fit_models(train, seed)
        for i in eval_indices:
            group = grouped[keys[i]]
            if not group[0]["faulty"]:
                continue
            for name, pipeline in zip(results, models):
                scores = pipeline.predict_proba(matrix(group))[:, 1]
                ordered = sorted(zip(group, scores), key=lambda pair: (-pair[1], pair[0]["service"]))
                rank = next((index for index, (r, _) in enumerate(ordered, 1) if r["label"]), 0)
                results[name].append(rank)
    return {"folds": folds, "methods": {name: {
        "faulty_runs": len(ranks), "top1_correct": sum(rank == 1 for rank in ranks),
        "top1": sum(rank == 1 for rank in ranks)/len(ranks) if ranks else None,
        "mrr": sum(1/rank if rank else 0 for rank in ranks)/len(ranks) if ranks else None,
    } for name, ranks in results.items()},
        "semantics": "Train-only grouped out-of-fold candidate ranking; development model selection "
                     "uses independent validation runs and the diagnostic gate."}


def fit_table(table, seed=42, *, allow_fixture=False):
    verify_table(table, allow_fixture=allow_fixture)
    rows = train_rows(table)
    counts, reasons = eligibility(rows)
    report = {"schema_version": 1, "source": table["source"], "seed": seed,
              "table_fingerprint": table["table_fingerprint"], "eligibility": counts,
              "reasons": reasons, "status": "deferred" if reasons else "trained",
              "final_research_results_pending": True}
    if reasons:
        return report, None
    lr, rf = fit_models(rows, seed)
    artifact = serialize_models(table, rows, seed, lr, rf)
    report["grouped_cv"] = grouped_cv(rows, seed)
    report["model_sha256"] = envelope(artifact)["sha256"]
    report["parameters"] = {"logistic": {"C": 1., "solver": "liblinear"},
                            "forest": {"n_estimators": 64, "max_depth": 4, "min_samples_leaf": 2}}
    report["training_only_preprocessing"] = {"logistic": "median imputer + scaler",
                                            "forest": "median imputer",
                                            "missing_indicators": "one per feature",
                                            "weighting": "equal total per independent run; balanced class weights"}
    return report, artifact


def train(data, table):
    if any((data.directory/name).exists() for name in ("final.json", "final-sampling.json", "final-ablation.json")):
        report = load(data.directory/"training.json")
        if report["table_fingerprint"] != table["table_fingerprint"]:
            raise NexusError("Held-out evaluation has frozen the training features")
        if report["status"] == "trained":
            load_model(data.store.root, data.profile, data.seed, AnalysisConfig.model_validate(table["config"]),
                       expected_table=table["table_fingerprint"])
        return report
    report, artifact = fit_table(table, data.seed)
    if artifact:
        save(data.directory/"model.json", envelope(artifact))
    save(data.directory/"training.json", report)
    return report


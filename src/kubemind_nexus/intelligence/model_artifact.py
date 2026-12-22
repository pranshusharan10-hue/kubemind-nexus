"""Safe JSON model inference. This module never opens evaluator label files."""
import hashlib
import json
import math
import struct
from importlib.metadata import version
from pathlib import Path
from typing import Literal

from pydantic import Field, model_validator

from ..models import Contract
from .features import FEATURES, FEATURE_SCHEMA
from .window import AnalysisConfig

DIMENSION = 2*len(FEATURES)
MAX_ARTIFACT_BYTES = 4*1024*1024
MODEL_PROFILES = ("available", "smoke", "pilot", "full")


def hash_json(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     allow_nan=False).encode()).hexdigest()


def vector(values):
    if set(values) != set(FEATURES):
        raise ValueError("Candidate feature schema differs from model schema")
    ordered = [values[name] for name in FEATURES]
    if any(x is not None and (not isinstance(x, (int, float)) or not math.isfinite(x))
           for x in ordered):
        raise ValueError("Non-finite candidate feature")
    return ordered + [float(x is None) for x in ordered]


class LogisticModel(Contract):
    medians: tuple[float, ...]
    means: tuple[float, ...]
    scales: tuple[float, ...]
    coefficients: tuple[float, ...]
    intercept: float

    @model_validator(mode="after")
    def dimensions(self):
        if any(len(v) != DIMENSION for v in (self.medians, self.means, self.scales, self.coefficients)):
            raise ValueError("Invalid logistic model dimensions")
        if any(x <= 0 for x in self.scales):
            raise ValueError("Invalid scaler")
        return self

    def predict(self, row):
        x = [m if v is None else v for v, m in zip(row, self.medians)]
        z = self.intercept+sum(coef*(v-center)/scale for coef, v, center, scale in
                               zip(self.coefficients, x, self.means, self.scales))
        return 1/(1+math.exp(-z)) if z >= 0 else math.exp(z)/(1+math.exp(z))


class Tree(Contract):
    left: tuple[int, ...] = Field(min_length=1, max_length=127)
    right: tuple[int, ...]
    feature: tuple[int, ...]
    threshold: tuple[float, ...]
    probability: tuple[float, ...]

    @model_validator(mode="after")
    def structure(self):
        n = len(self.left)
        if any(len(v) != n for v in (self.right, self.feature, self.threshold, self.probability)):
            raise ValueError("Inconsistent decision tree dimensions")
        if any(not 0 <= v <= 1 for v in self.probability):
            raise ValueError("Invalid leaf probabilities")
        seen, pending = set(), [0]
        while pending:
            index = pending.pop()
            if not 0 <= index < n or index in seen:
                raise ValueError("Invalid tree link or cycle")
            seen.add(index)
            left, right = self.left[index], self.right[index]
            if left == right == -1:
                continue
            if not 0 <= left < n or not 0 <= right < n or not 0 <= self.feature[index] < DIMENSION:
                raise ValueError("Invalid decision tree split")
            pending.extend((left, right))
        if len(seen) != n:
            raise ValueError("Unreachable tree nodes")
        return self

    def predict(self, row):
        index = 0
        while self.left[index] != -1:
            index = (self.left[index] if row[self.feature[index]] <= self.threshold[index]
                     else self.right[index])
        return self.probability[index]


class ForestModel(Contract):
    medians: tuple[float, ...]
    trees: tuple[Tree, ...] = Field(min_length=1, max_length=128)

    @model_validator(mode="after")
    def dimensions(self):
        if len(self.medians) != DIMENSION:
            raise ValueError("Invalid forest model dimensions")
        return self

    def predict(self, row):
        # sklearn tree prediction uses float32 features.
        x = [struct.unpack("f", struct.pack("f", m if v is None else v))[0]
             for v, m in zip(row, self.medians)]
        return sum(tree.predict(x) for tree in self.trees)/len(self.trees)


class ModelArtifact(Contract):
    schema_version: Literal[1] = 1
    feature_schema: Literal[1] = FEATURE_SCHEMA
    features: tuple[str, ...]
    source: Literal["local_kubernetes", "test_fixture"]
    sklearn_version: str
    config_fingerprint: str
    split_fingerprint: str
    table_fingerprint: str
    input_fingerprint: str
    seed: int
    train_run_ids: tuple[str, ...]
    logistic: LogisticModel
    forest: ForestModel

    @model_validator(mode="after")
    def compatible(self):
        if self.features != FEATURES or self.sklearn_version != version("scikit-learn"):
            raise ValueError("Incompatible feature order or scikit-learn version")
        return self

    def score(self, values, method):
        row = vector(values)
        if method in ("logistic", "hybrid"):
            return self.logistic.predict(row)
        if method == "forest":
            return self.forest.predict(row)
        raise ValueError("Unknown learned method")

    def feature_effects(self, values, method):
        """One-feature replacement sensitivity on the training reference vector."""
        row = vector(values)
        model = self.forest if method == "forest" else self.logistic
        score = model.predict(row)
        effects = {}
        for index, name in enumerate(FEATURES):
            reference = row.copy()
            for column in (index, index+len(FEATURES)):
                reference[column] = model.medians[column]
            effects[name] = score-model.predict(reference)
        return effects


class ModelUnavailable(ValueError):
    pass


def envelope(model: ModelArtifact) -> dict:
    payload = model.model_dump(mode="json")
    return {"payload": payload, "sha256": hash_json(payload)}


def read_json(path):
    if path.stat().st_size > MAX_ARTIFACT_BYTES:
        raise ValueError("Model artifact exceeds permitted size")
    return json.loads(path.read_text(encoding="utf-8"))


def read_artifact(path: Path, config: AnalysisConfig, *, allow_fixture=False) -> ModelArtifact:
    try:
        wrapper = read_json(path)
        if hash_json(wrapper["payload"]) != wrapper["sha256"]:
            raise ValueError("Model checksum mismatch")
        model = ModelArtifact.model_validate(wrapper["payload"])
        if model.config_fingerprint != hash_json(config.model_dump(mode="json")):
            raise ValueError("Model analysis configuration differs")
        if model.source != "local_kubernetes" and not allow_fixture:
            raise ValueError("Fixture model cannot diagnose real incidents")
        return model
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise ModelUnavailable(str(exc)) from exc


def load_model(root: Path, profile: str, seed: int, config: AnalysisConfig,
               *, expected_table: str | None = None) -> ModelArtifact:
    if profile not in MODEL_PROFILES or not isinstance(seed, int):
        raise ModelUnavailable("Invalid model profile")
    directory = root/"analysis"/"v1"/f"{profile}-{seed}"
    try:
        meta = read_json(directory/"training.json")
        if meta["status"] != "trained":
            raise ValueError("Training deferred or incompatible")
        path = directory/"model.json"
        model = read_artifact(path, config)
        if meta["model_sha256"] != envelope(model)["sha256"]:
            raise ValueError("Training report and model artifact differ")
        if expected_table is not None and model.table_fingerprint != expected_table:
            raise ValueError("Model was trained on a different feature table")
        return model
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise ModelUnavailable(str(exc)) from exc


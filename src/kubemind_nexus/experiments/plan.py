import hashlib
import json
import random
from typing import Literal
from pydantic import Field, model_validator

from ..models import Contract

TARGETS = ("checkout", "inventory", "payment")
FAULTS = ("latency", "errors", "cpu", "memory", "revision")
CONTROLS = ("steady", "burst", "rollout", "variation")


class Case(Contract):
    family: Literal["latency", "errors", "cpu", "memory", "revision", "steady", "burst",
                    "rollout", "variation", "distractor"]
    target: Literal["checkout", "inventory", "payment"] | None = None
    traffic: Literal["normal", "burst"] = "normal"
    seed: int
    workload_seed: int
    repetition: int = Field(ge=0)
    intensity: int = 0
    fraction: float = Field(default=1, gt=0, le=1)
    baseline: int = Field(default=45, ge=40, le=90)
    incident: int = Field(default=30, ge=25, le=60)
    recovery: int = Field(default=40, ge=35, le=90)

    @model_validator(mode="after")
    def bounds(self):
        limits = {"latency": (10, 350), "errors": (1, 60), "cpu": (1, 30),
                  "memory": (4, 24), "revision": (250, 250), "distractor": (10, 350)}
        if self.family in limits:
            low, high = limits[self.family]
            if not self.target or not low <= self.intensity <= high:
                raise ValueError("Invalid target or fault intensity")
        elif self.intensity or (self.family == "rollout") != bool(self.target):
            raise ValueError("Invalid healthy control")
        if self.family == "distractor" and self.target != "inventory":
            raise ValueError("Distractor targets inventory with an unrelated payment rollout")
        return self

    @property
    def root(self):
        return self.target if self.family in (*FAULTS, "distractor") else None

    @property
    def key(self):
        return hashlib.sha256(self.model_dump_json().encode()).hexdigest()


def matrix(profile: str, seed: int = 42, timing: dict | None = None) -> list[Case]:
    rng = random.Random(seed)
    if profile == "smoke":
        specs = [("steady", None, "normal", 0), ("latency", "inventory", "normal", 0),
                 ("errors", "payment", "normal", 0)]
    elif profile == "pilot":
        specs = [(family, TARGETS[i % 3], "normal", 0) for i, family in enumerate(FAULTS)]
        specs += [(family, "payment" if family == "rollout" else None,
                   "burst" if family == "burst" else "normal", 0) for family in CONTROLS]
        specs += [("distractor", "inventory", "normal", 0)]
    elif profile == "full":
        specs = [(f, target, traffic, repeat) for f in FAULTS for target in TARGETS
                 for traffic in ("normal", "burst") for repeat in range(2)]
        specs += [(f, TARGETS[repeat] if f == "rollout" else None,
                   "burst" if f == "burst" else "normal", repeat)
                  for f in CONTROLS for repeat in range(3)]
    else:
        raise ValueError("Unknown experiment profile")
    cases = []
    for family, target, traffic, repeat in specs:
        intensities = {"latency": [200, 300, 350], "errors": [35, 45, 55],
                       "cpu": [16, 22, 30], "memory": [18, 21, 24],
                       "revision": [250], "distractor": [250]}
        cases.append(Case(family=family, target=target, traffic=traffic, repetition=repeat,
                          seed=rng.randrange(2**31), workload_seed=rng.randrange(2**31),
                          intensity=rng.choice(intensities.get(family, [0])),
                          baseline=rng.choice([40, 45, 50]), incident=rng.choice([30, 35, 40]),
                          recovery=40))
    rng.shuffle(cases)
    if timing:
        cases = [Case.model_validate(case.model_dump() | timing) for case in cases]
    return cases


def describe(profile, seed, timing=None):
    cases = matrix(profile, seed, timing)
    seconds = sum(c.baseline+c.incident+c.recovery+70 +
                  (105 if c.family in ("revision", "rollout", "distractor") else 0) for c in cases)
    return {"schema_version": 1, "profile": profile, "seed": seed, "count": len(cases),
            "estimated_seconds": seconds, "estimated_storage_mib": len(cases)*2,
            "cases": [json.loads(c.model_dump_json()) | {"id": c.key} for c in cases]}


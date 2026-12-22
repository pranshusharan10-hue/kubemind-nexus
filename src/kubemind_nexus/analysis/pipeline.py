"""Resumable evaluator workflow over immutable recorded telemetry, never a lab runner."""
from pathlib import Path
import hashlib

from ..config import NexusError
from ..experiments.checkpoint import load, save
from ..intelligence.window import AnalysisConfig
from .benchmark import ablations, comparison, final_protocol, freeze, sampling
from .dataset import ResearchData, fingerprint
from .prepare import prepare
from .reports import generate_report
from .training import train, verify_table

ENGINE_VERSION = 1


def audit(data):
    result = data.audit()
    save(data.directory/"audit.json", result)
    save(data.directory/"analysis-split.json", {"schema_version": 1,
         "split_fingerprint": data.split_fingerprint, "assignments": data.manifest})
    return result


def read_table(data, config):
    path = data.directory/"features.json"
    if not path.exists():
        raise NexusError("Prepare the development features first")
    table = load(path)
    verify_table(table)
    if (table["input_fingerprint"] != data.input_fingerprint(config)
            or table["split_fingerprint"] != data.split_fingerprint
            or table["config_fingerprint"] != fingerprint(config.model_dump(mode="json"))):
        raise NexusError("Prepared features are stale; prepare a new feature table")
    return table


def run_comparison(data, config, seeds):
    table = read_table(data, config)
    if any((data.directory/name).exists() for name in ("final.json", "final-sampling.json", "final-ablation.json")):
        protocol = final_protocol(data, table, config, validate=False)
        if list(seeds) != protocol["sampling_seeds"]:
            raise NexusError("Held-out evaluation has frozen the sampling seeds")
        return load(data.directory/"comparison.json")
    result = comparison(data, table, config)
    freeze(data, table, result, config, seeds)
    save(data.directory/"comparison.json", result)
    return result


def run_final(data, config):
    data.require_final_dataset()
    table = read_table(data, config)
    protocol = final_protocol(data, table, config)
    path = data.directory/"final.json"
    if path.exists():
        result = load(path)
        if (result.get("protocol_fingerprint") != protocol["protocol_fingerprint"]
                or result.get("input_fingerprint") != data.input_fingerprint(config, "test")):
            raise NexusError("A different held-out evaluation is already frozen")
        return result
    result = comparison(data, table, config, split="test", protocol=protocol)
    result["protocol_fingerprint"] = protocol["protocol_fingerprint"]
    save(path, result)
    return result


def run_sampling(data, config, seeds, *, final=False):
    protocol = final_protocol(data, read_table(data, config), config) if final else None
    if final:
        frozen = tuple(protocol.get("sampling_seeds", [42]))
        if seeds and tuple(seeds) != frozen:
            raise NexusError("Held-out sampling seeds differ from the frozen protocol")
        seeds = frozen
    seeds = seeds or (42,)
    path = data.directory/("final-sampling.json" if final else "sampling.json")
    if final and path.exists():
        result = load(path)
        if (result.get("protocol_fingerprint") != protocol["protocol_fingerprint"]
                or result.get("input_fingerprint") != data.input_fingerprint(config, "test")):
            raise NexusError("Held-out sampling study is already frozen")
        return result
    result = sampling(data, config, split="test" if final else "development", seeds=seeds, protocol=protocol)
    if final:
        result["protocol_fingerprint"] = protocol["protocol_fingerprint"]
    save(path, result)
    return result


def run_ablation(data, config, *, final=False):
    protocol = final_protocol(data, read_table(data, config), config) if final else None
    path = data.directory/("final-ablation.json" if final else "ablation.json")
    if final and path.exists():
        result = load(path)
        if (result.get("protocol_fingerprint") != protocol["protocol_fingerprint"]
                or result.get("input_fingerprint") != data.input_fingerprint(config, "test")):
            raise NexusError("Held-out ablation study is already frozen")
        return result
    result = ablations(data, config, split="test" if final else "development", protocol=protocol)
    if final:
        result["protocol_fingerprint"] = protocol["protocol_fingerprint"]
    save(path, result)
    return result


def artifact_digest(path: Path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def pipeline(data: ResearchData, config: AnalysisConfig, seeds=(42,), *, final=False):
    if final:
        data.require_final_dataset()
    signature = fingerprint({"engine": ENGINE_VERSION, "input": data.input_fingerprint(config),
                             "seeds": list(seeds), "config": config.model_dump(mode="json")})
    state_file = data.directory/"pipeline.json"
    state = load(state_file) if state_file.exists() else {}
    if state.get("signature") != signature:
        if any((data.directory/name).exists() for name in ("final.json", "final-sampling.json", "final-ablation.json")):
            raise NexusError("A completed final evaluation has frozen the dataset/protocol")
        state = {"schema_version": 1, "signature": signature, "stages": {}}
    completed, reused = [], []
    dirty = False

    def stage(name, call, outputs):
        nonlocal dirty
        previous = state["stages"].get(name)
        if not dirty and previous and all((data.directory/f).exists() and artifact_digest(data.directory/f) == sha
                            for f, sha in previous.items()):
            reused.append(name)
            return
        result = call()
        dirty = True
        filenames = outputs(result)
        state["stages"][name] = {f: artifact_digest(data.directory/f) for f in filenames}
        save(state_file, state)
        completed.append(name)

    stage("audit", lambda: audit(data), lambda _: ["audit.json", "analysis-split.json"])
    stage("prepare", lambda: prepare(data, config), lambda _: ["features.json"])
    stage("train", lambda: train(data, read_table(data, config)),
          lambda r: ["training.json"]+(["model.json"] if r["status"] == "trained" else []))
    stage("compare", lambda: run_comparison(data, config, seeds), lambda _: ["comparison.json", "protocol.json"])
    stage("sampling", lambda: run_sampling(data, config, seeds), lambda _: ["sampling.json"])
    stage("ablation", lambda: run_ablation(data, config), lambda _: ["ablation.json"])
    stage("report", lambda: generate_report(data.directory),
          lambda r: ["report.json", r["markdown"], r["csv"], *r["charts"]])
    if final:
        stage("final", lambda: run_final(data, config), lambda _: ["final.json"])
        stage("final-sampling", lambda: run_sampling(data, config, seeds, final=True),
              lambda _: ["final-sampling.json"])
        stage("final-ablation", lambda: run_ablation(data, config, final=True), lambda _: ["final-ablation.json"])
        stage("final-report", lambda: generate_report(data.directory, final=True),
              lambda r: ["final-report.json", r["markdown"], r["csv"], *r["charts"]])
    return {"profile": data.profile, "seed": data.seed, "directory": str(data.directory),
            "completed_stages": completed, "reused_stages": reused,
            "final_research_results_pending": not final}


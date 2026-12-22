"""Evaluator attaches labels only after the investigator has built evidence."""
from ..experiments.checkpoint import save
from ..intelligence.features import FEATURE_SCHEMA, build_features
from ..intelligence.window import AnalysisConfig
from ..config import NexusError
from .dataset import ResearchData, content_digest, fingerprint


def prepare(data: ResearchData, config: AnalysisConfig = AnalysisConfig()):
    if any((data.directory/name).exists() for name in ("final.json", "final-sampling.json", "final-ablation.json")):
        from .pipeline import read_table
        return read_table(data, config)
    rows, seen, digests = [], set(), {}
    for incident in data.incidents():
        snapshot = incident.snapshot(data.store, config)
        digest = content_digest(snapshot)
        if digest in seen:
            raise NexusError("Duplicate recording content in independent development cases")
        seen.add(digest)
        digests[str(incident.run_id)] = digest
        features = build_features(snapshot, config)
        for candidate in features.candidates:
            rows.append({"run_id": str(incident.run_id), "group": incident.group,
                         "split": incident.split, "family": incident.family,
                         "service": candidate.service, "label": int(candidate.service == incident.root),
                         "faulty": incident.root is not None, "values": candidate.values})
    table = {"schema_version": FEATURE_SCHEMA, "source": "local_kubernetes",
             "profile": data.profile, "seed": data.seed,
             "config": config.model_dump(mode="json"),
             "config_fingerprint": fingerprint(config.model_dump(mode="json")),
             "split_fingerprint": data.split_fingerprint,
             "input_fingerprint": data.input_fingerprint(config),
             "content_digests": digests, "rows": rows}
    table["table_fingerprint"] = fingerprint(table)
    save(data.directory/"features.json", table)
    return table


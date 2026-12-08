#!/usr/bin/env python3
"""Fill the derived fields of a comfy.workflow@1 DRAFT contract in place: the ext contract gate digest
and runtime.determinism (what the graph fixes). Never run on a lock; sealing is check.py's job.

    python3 -B $RENDER_RUN/adapters/draft.py recipes/<name>-v<N>.draft.json
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import mq_comfy  # noqa: E402


def main(path):
    path = Path(path)
    if not path.name.endswith(".draft.json"):
        raise SystemExit("draft.py only edits *.draft.json files")
    contract = json.loads(path.read_text())
    ex = contract["execution"]
    gate = mq_comfy.pinned_module(contract, "mq_contract_gate", "mq_engine_comfy.contract")
    spec = ex["spec"]
    graph = spec["payload"]["graph"]
    models = {}
    for name in sorted(gate.model_names(graph)):
        matches = [a for a in ex["artifacts"].values() if a["role"] == "model" and a["path"].replace("\\", "/").lower().endswith("/" + name.replace("\\", "/").lower())]
        if len(matches) != 1:
            raise SystemExit(f"weight {name!r} needs exactly one role=model artifact; found {len(matches)}")
        models[name] = matches[0]["sha256"]
    runtime = {k: ex["runtime"]["software"][k] for k in ("comfyui_version", "pytorch_version", "python_version")}
    pinned = {"sha256": gate.gate_digest(graph, spec["inputs"], models, runtime), "runtime": runtime, "models": models}
    spec["ext"] = {mq_comfy.IMPLEMENTATION: {"v": 1, "params": {"contract": pinned}}}
    ex["runtime"]["determinism"] = mq_comfy.determinism_from_graph(graph)
    path.write_text(json.dumps(contract, indent=2, ensure_ascii=False) + "\n")
    print(f"draft updated: gate digest {pinned['sha256']}; {len(models)} weights pinned")


if __name__ == "__main__":
    main(sys.argv[1])

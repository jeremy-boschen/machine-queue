"""Contracts and offers (docs/PROTOCOL.md).

A contract (`contracts/<task>.json`) is the implementation-agnostic tool: an open JSON Schema for the
payload, named input and output slots with MIME types, and a revision. Revisions only add optional
fields (marked `"x-revision": N` on the property) or widen limits.

An offer is what one engine does of a contract, sent in its registration:

    {"implementation": "example-app", "revision": 1, "narrow": {JSON Schema}, "ext": {"example-app": 1},
     "facts": {"device": "cuda", "accelerator": "NVIDIA GeForce RTX 4070", "vram_gib": 12,
               "os": "windows", "arch": "x86_64", "provider": "local"}}

A call fits an offer when its payload matches the contract and the offer's narrowing, it uses no field
added after the offer's revision, every `ext` key it sends is one the offer accepts (or is marked
`"optional": true`), and its inputs fill the contract's slots. The reasons it does not fit are the "why not
here" text apps show. An engine registering without an offer is served as before: its own input_schema is
its whole offer, and its calls are not checked against a contract.

`ext` on a call is keyed by implementation, after the Vercel AI SDK's providerOptions (keyed by provider):
`{"media-worker": {"v": 1, "params": {...}, "optional": true}}`. Unlike A2A, where an agent marks an
extension it requires, here the caller marks an extension it can do without.
"""
import functools
import json
import re
from pathlib import Path

CONTRACTS = Path(__file__).resolve().parent.parent / "contracts"
FACTS = ("device", "accelerator", "vram_gib", "os", "arch", "provider")
EXT_KEY = r"[a-z0-9][a-z0-9_.-]{0,60}"


@functools.cache
def contracts(folder=CONTRACTS):
    out = {}
    for path in sorted(Path(folder).glob("*.json")):
        c = json.loads(path.read_text(encoding="utf-8"))
        out[c["task"]] = c
    return out


def contract(task):
    return contracts().get(task)


def schema_errors(schema, value, limit=10, prefix="payload"):
    from jsonschema import Draft202012Validator
    errors = sorted(Draft202012Validator(schema).iter_errors(value), key=lambda e: list(e.absolute_path))
    return [(prefix + "".join(f"[{p!r}]" if isinstance(p, int) else f".{p}" for p in e.absolute_path)) + ": " + e.message
            for e in errors[:limit]]


def check_ext(ext):
    """Refuse a malformed ext: {implementation: {"v": int, "params": object, "optional": bool}}."""
    if not isinstance(ext, dict):
        raise ValueError("ext must be an object keyed by implementation")
    for key, value in ext.items():
        if not re.fullmatch(EXT_KEY, key):
            raise ValueError(f"ext key {key!r}: lowercase implementation name")
        if not isinstance(value, dict) or set(value) - {"v", "params", "optional"}:
            raise ValueError(f"ext.{key} takes v, params and optional")
        if not isinstance(value.get("v"), int) or isinstance(value.get("v"), bool) or value["v"] < 1:
            raise ValueError(f"ext.{key}.v must be a positive integer")
        if not isinstance(value.get("params", {}), dict) or not isinstance(value.get("optional", False), bool):
            raise ValueError(f"ext.{key}: params is an object, optional a boolean")


def normalize(task, registration, capabilities):
    """An engine's offer for a task as the registry shows it. Without an offer: a legacy offer holding the
    engine's own input schema."""
    offer = registration.get("offer")
    if offer is None:
        return {"implementation": None, "legacy": True, "schema": registration.get("input_schema"),
                "facts": {}, "ext": {}}
    facts = {k: v for k, v in (offer.get("facts") or {}).items() if v is not None}
    return {"implementation": offer["implementation"], "legacy": False, "revision": offer.get("revision", 1),
            "narrow": offer.get("narrow"), "ext": offer.get("ext") or {}, "facts": facts, "inputs": offer.get("inputs"),
            "declared_class": offer.get("output_class")}


def lacking(capabilities, facts, requires):
    """What of requires an engine lacks: {key: [values]}. Facts count as one-value capabilities, so
    requires {"device": ["cuda"]} matches an offer whose facts say device cuda."""
    out = {}
    for key, values in (requires or {}).items():
        offered = capabilities.get(key)
        offered = set(offered) if isinstance(offered, list) else set()
        if key in facts:
            offered.add(str(facts[key]))
        missing = sorted(set(values) - offered)
        if missing:
            out[key] = missing
    return out


def reasons(task, offer, call):
    """Why call (a task spec: payload, ext, revision, inputs) does not fit offer; empty when it fits."""
    payload = call.get("payload") or {}
    if offer.get("legacy"):
        out = schema_errors(offer["schema"], payload) if offer.get("schema") else []
        return out + [f"ext {k}: {_who(offer)} takes no ext" for k, v in (call.get("ext") or {}).items() if not v.get("optional")]
    c = contract(task) or {}
    out = []
    if c:
        out += schema_errors(c["input_schema"], payload)
        props = c["input_schema"].get("properties", {})
        late = sorted(k for k in payload if props.get(k, {}).get("x-revision", 1) > offer.get("revision", 1))
        out += [f"payload.{k}: added in revision {props[k]['x-revision']}; {_who(offer)} has revision {offer.get('revision', 1)}" for k in late]
        slots = c.get("inputs") or {}
        names = set(call.get("inputs") or {})
        out += [f"input {n}: {task} has no such input (it takes {', '.join(sorted(slots)) or 'none'})" for n in sorted(names - set(slots))]
        out += [f"input {n}: required" for n, s in sorted(slots.items()) if s.get("required") and n not in names]
        if offer.get("inputs") is not None:
            out += [f"input {n}: {_who(offer)} does not take it" for n in sorted((names & set(slots)) - set(offer["inputs"]))]
    if call.get("revision") and call["revision"] > offer.get("revision", 1):
        out.append(f"needs revision {call['revision']}; {_who(offer)} has revision {offer.get('revision', 1)}")
    if offer.get("narrow"):
        out += [e.replace("payload", "payload (here)", 1) for e in schema_errors(offer["narrow"], payload)]
    for key, value in (call.get("ext") or {}).items():
        accepted = offer["ext"].get(key)
        if accepted is None:
            if not value.get("optional"):
                out.append(f"ext {key}: {_who(offer)} does not take it")
        elif value["v"] > accepted:
            out.append(f"ext {key}: version {value['v']}; {_who(offer)} takes up to {accepted}")
    return out


def _who(offer):
    return offer.get("implementation") or "this engine"


DECAY = 0.85  # each older run counts this much less than the one after it


def output_class(offer, engine, pool):
    """The offer's output class: as declared, else implementation/device family (example-app/cuda). An engine
    with no offer is a class of its own: nothing says another gives the same output."""
    if offer.get("declared_class"):
        return offer["declared_class"]
    if offer.get("legacy"):
        return f"engine:{engine}@{pool}"
    return f"{offer['implementation']}/{offer['facts'].get('device') or 'unknown'}"


def estimate(runs):
    """{typical, low, high, runs} in seconds from run times, newest first, weighted by recency (the median
    and the 10th and 90th percentiles of the weighted runs); None with no runs."""
    if not runs:
        return None
    weighted = sorted((r, DECAY ** i) for i, r in enumerate(runs))
    total = sum(w for _, w in weighted)

    def quantile(q):
        seen = 0.0
        for value, w in weighted:
            seen += w
            if seen >= q * total:
                return round(value, 1)
        return round(weighted[-1][0], 1)
    return {"typical": quantile(0.5), "low": quantile(0.1), "high": quantile(0.9), "runs": len(runs)}


CLOSE = 1.5  # estimates within this factor count as the same cost
NOTICEABLE = 1.0  # nor does a gap of less than a second matter (0.04 s against 0.1 s is not worth a choice)


def choice(targets):
    """Whether "which tool, where" matters for these targets (from tools.targets): shown when the fitting,
    online, unpaid pools span more than one output class or differ in cost by more than CLOSE (and by a
    second or more); else the fastest (or first) pool is the pick. {show, classes, pick, why}."""
    fits = [t for t in targets if t["fits"] and t["online"] and not t["paid"]]
    classes = sorted({t["output_class"] for t in fits if t.get("output_class")})
    known = [t["estimate"]["typical"] for t in fits if t.get("estimate")]
    timed = sorted((t["estimate"]["typical"], i) for i, t in enumerate(fits) if t.get("estimate"))
    pick = fits[timed[0][1]]["pool"] if timed else (fits[0]["pool"] if fits else None)
    if len(fits) < 2:
        return {"show": False, "classes": classes, "pick": pick, "why": "one place can run it" if fits else "nowhere can run it now"}
    if len(classes) > 1:
        return {"show": True, "classes": classes, "pick": pick, "why": "outputs differ by where it runs"}
    if len(known) > 1 and max(known) > CLOSE * min(known) and max(known) - min(known) >= NOTICEABLE:
        return {"show": True, "classes": classes, "pick": pick, "why": "run times differ"}
    return {"show": False, "classes": classes, "pick": pick, "why": "every place gives the same output at about the same cost"}

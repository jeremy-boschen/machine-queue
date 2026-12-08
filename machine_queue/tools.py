"""The task registry as tools, shared by every caller; and job results shaped for an agent's client.

Every queue and the gateway serve the same tool list over HTTP (`GET /api/tools`, `POST /api/tools/{name}`,
`POST /api/tools/{name}/targets`); the MCP server is a thin layer over it, and apps use it directly.
Callers share the tools and submission; results stay per transport.

MCP tool results go into the agent's model context, not to its disk, and clients cap their size (Claude
Code: 25,000 tokens by default). So results carry small text inline, images as previews, and everything
else as scp/HTTP locations to copy from."""
import base64
import io
import json
from pathlib import Path
import re

from . import offers

TEXT_INLINE_MAX = 32 * 1024
PREVIEW_MAX_BYTES = 1024 * 1024
PREVIEW_MAX_SIDE = 1568
WAIT_MAX_SECONDS = 120

QUEUE_FIELDS = {
    "name": {"type": "string", "maxLength": 200, "description": "Short label for the queue dashboard."},
    "purpose": {"type": "string", "minLength": 10, "maxLength": 2000, "description": "Why this work is needed."},
    "inputs": {"type": "object", "additionalProperties": {"type": "string", "pattern": "^sha256:[0-9a-f]{64}$"},
               "description": "Named input files as blob references from upload_blob."},
    "retention": {"type": "object", "description": "{\"mode\": \"until_ack\", \"max_seconds\": N} (default) or "
                  "{\"mode\": \"duration\", \"seconds\": N}. Outputs are capped at 7 days."},
    "idempotency_key": {"type": "string", "maxLength": 200, "description": "Stable key so a retried call returns the same job."},
    "priority_hint": {"type": "integer", "minimum": -1000, "maximum": 1000, "description": "Advisory only; the queue is FIFO."},
    "client_ref": {"type": "string", "maxLength": 500, "description": "Opaque string echoed back on the job."},
    "requires": {"type": "object", "additionalProperties": {"type": "array", "items": {"type": "string"}},
                 "description": "Only engines whose capabilities list all these values may run the job, e.g. "
                                "{\"adapters\": [\"x.safetensors\"]}. See list_tasks for each engine's capabilities."},
    "held": {"type": "boolean", "description": "Submit held: it waits until resumed with control_job."},
    "not_before": {"type": "string", "maxLength": 64,
                   "description": "Do not start before this time: ISO-8601 with a UTC offset or Z, e.g. 2000-01-01T14:45:00-05:00. "
                                  "Until then the job waits queued, holding no slots; a past time starts as usual."},
    "timeout_seconds": {"type": "integer", "minimum": 1, "maximum": 604800, "description": "Longest the job may run (default one day)."},
    "output_timeout_seconds": {"type": "integer", "minimum": 5, "maximum": 3600,
                               "description": "Longest the engine may go without reporting progress (default 300)."},
    "cost_estimate_cents": {"type": "integer", "minimum": 0, "description": "Paid pools only: expected cost in US cents."},
    "cost_cap_cents": {"type": "integer", "minimum": 0, "description": "Paid pools only: the most this job may cost, in US cents; "
                       "the pool holds it against its monthly budget."},
    "wait_seconds": {"type": "integer", "minimum": 0, "maximum": WAIT_MAX_SECONDS,
                     "description": "Wait up to this long for the result before returning the job ID."},
}


def _base(task):
    return re.sub(r"[^a-z0-9_]", "_", task.split("@")[0])


GATEWAY_FIELDS = {
    "deliver_to": {"type": "string", "description": "Absolute local folder: once the job succeeds within wait_seconds, "
                   "the gateway copies its outputs there and checks their SHA-256 (or call get_job with deliver_to later)."},
    "input_files": {"type": "object", "additionalProperties": {"type": "string"},
                    "description": "Named local input files (absolute paths on this machine); uploaded to the job's pool for you."},
}


SKILL_TASKS = Path(__file__).resolve().parent.parent / "skills" / "render-run" / "tasks"


def gated_tasks():
    """Task types with a render-run contract note (skills/render-run/tasks/<task>.md): their tools say so."""
    return {path.stem for path in SKILL_TASKS.glob("*.md")} if SKILL_TASKS.is_dir() else set()


def contract_note(task):
    if task not in gated_tasks():
        return ""
    return (f" A project render of this task runs under a sealed render-run contract (read resource queue://skill/{task} "
            "and queue://skill/render-run first; submit through the project's reviewed adapter and run.py with ext "
            "carrying the contract), never as a direct call with hand-written settings; the worker verifies the contract "
            "and refuses drift. A call without a contract is unverified.")


def task_tools(registry, gateway=False):
    """One tool per registered task type. The newest major version of a capability gets the plain name
    (image_generate); older majors keep a suffix (image_generate_v1). Engines' pools become a pool choice."""
    latest = {}
    for entry in registry:
        base, major = _base(entry["task"]), int(entry["task"].split("@")[1])
        latest[base] = max(latest.get(base, 0), major)
    tools = []
    for entry in registry:
        base, major = _base(entry["task"]), int(entry["task"].split("@")[1])
        name = base if latest[base] == major else f"{base}_v{major}"
        online = [e["engine"] + (f" ({e['pool']})" if e.get("pool") else "") for e in entry["engines"] if e["online"]]
        availability = f"Served by {', '.join(online)}." if online else "No engine is online now; the job will wait."
        payload = {k: v for k, v in entry["input_schema"].items() if k not in ("$schema", "$id", "$defs", "definitions")}
        fields = dict(QUEUE_FIELDS)
        pools = sorted({e["pool"] for e in entry["engines"] if e.get("pool")})
        if pools:
            fields["pool"] = {"type": "string", "enum": pools, "description": "Where it runs. Omit for the default: "
                              + ("this machine's pool when an engine there has what requires names, else the task's "
                                 "configured default, else the only pool that has it." if gateway else "any engine serving the task.")}
        fields["ext"] = {"type": "object", "description": "Implementation extras keyed by implementation: "
                         "{\"<implementation>\": {\"v\": 1, \"params\": {...}, \"optional\": true}}. A call with ext "
                         "runs only where that implementation serves it, unless optional. See list_tasks for offers.",
                         "additionalProperties": {"type": "object", "properties": {
                             "v": {"type": "integer", "minimum": 1}, "params": {"type": "object"}, "optional": {"type": "boolean"}},
                             "required": ["v"], "additionalProperties": False}}
        fields["revision"] = {"type": "integer", "minimum": 1, "description": "The contract revision this call relies on; "
                              "offers with an older one are skipped."}
        if gateway:
            fields.update(GATEWAY_FIELDS)
        schema = {"type": "object", "properties": {"payload": payload, **fields},
                  "required": ["payload"], "additionalProperties": False}
        # "#/$defs/..." references inside the payload schema resolve against the tool schema's root.
        for key in ("$defs", "definitions"):
            if key in entry["input_schema"]:
                schema[key] = entry["input_schema"][key]
        tools.append({
            "name": name,
            "task": entry["task"],
            "description": f"{entry['description']}\n\nQueue task {entry['task']}. {availability} Returns a job; "
                           + ("use get_job for the result, give deliver_to to receive the files, then ack_job." if gateway else
                              "use get_job for the result, copy files with scp from the ssh location, then ack_job.")
                           + contract_note(entry["task"]),
            "inputSchema": schema,
        })
    return tools


SPEC_KEYS = ("ext", "revision", "inputs", "idempotency_key", "priority_hint", "client_ref", "requires", "pool", "held", "not_before",
             "timeout_seconds", "output_timeout_seconds", "cost_estimate_cents", "cost_cap_cents")


def task_spec(task, arguments):
    spec = {"version": 2, "kind": "task", "task": task, "payload": arguments["payload"],
            "name": arguments.get("name") or f"{task} for an agent",
            "purpose": arguments.get("purpose") or f"Agent request through MCP for {task}",
            "retention": arguments.get("retention") or {"mode": "until_ack"}}
    for key in SPEC_KEYS:
        if arguments.get(key) is not None:
            spec[key] = arguments[key]
    return spec


def find_tool(tools, name):
    """The tool called name; KeyError (404) when no engine registers it now."""
    for tool in tools:
        if tool["name"] == name:
            return tool
    raise KeyError(f"no tool {name}; GET /api/tools lists them")


CALL_KEYS = {"tool", "revision", "args", "ext", "files", "pool", "requires", "queue", "follow"}
FOLLOW_KEYS = ("wait_seconds", "deliver_to")


def canonical_call(tools, name, arguments):
    """A tool call as a face receives it (tool name, arguments) as the one canonical call every face makes:
    {tool: task id, revision, args: the payload, ext, files: named local paths, pool, requires,
    queue: the queue fields, follow: {wait_seconds, deliver_to}}. Refuses arguments the tool does not take."""
    tool = find_tool(tools, name)
    if not isinstance(arguments, dict) or not isinstance(arguments.get("payload"), dict):
        raise ValueError(f"{name} needs a payload object")
    unknown = sorted(set(arguments) - set(tool["inputSchema"]["properties"]))
    if unknown:
        raise ValueError(f"{name} does not take {', '.join(unknown)}")
    queue = {k: v for k, v in arguments.items() if k in QUEUE_FIELDS and k not in ("requires", *FOLLOW_KEYS) and v is not None}
    return {"tool": tool["task"], "revision": arguments.get("revision"), "args": arguments["payload"],
            "ext": arguments.get("ext") or {}, "files": arguments.get("input_files") or {},
            "pool": arguments.get("pool"), "requires": arguments.get("requires"), "queue": queue,
            "follow": {k: arguments[k] for k in FOLLOW_KEYS if arguments.get(k) is not None}}


def call_spec(tools, call):
    """The task spec a canonical call submits. call.tool is a task id (image.generate@1) or a tool name."""
    if not isinstance(call, dict) or set(call) - CALL_KEYS:
        raise ValueError("a call takes only " + ", ".join(sorted(CALL_KEYS)))
    tool = next((t for t in tools if call.get("tool") in (t["task"], t["name"])), None)
    if tool is None:
        raise KeyError(f"no tool {call.get('tool')}; GET /api/tools lists them")
    if not isinstance(call.get("args"), dict):
        raise ValueError(f"{tool['name']} needs args (its payload) as an object")
    queue = call.get("queue") or {}
    unknown = sorted(set(queue) - set(QUEUE_FIELDS))
    if unknown:
        raise ValueError(f"unknown queue fields: {', '.join(unknown)}")
    return task_spec(tool["task"], {**queue, "payload": call["args"], "pool": call.get("pool"), "requires": call.get("requires"),
                                    "ext": call.get("ext") or None, "revision": call.get("revision")})


def tool_spec(tools, name, arguments):
    """A task spec from a tool call, refusing arguments the tool does not take."""
    call = canonical_call(tools, name, arguments)
    return find_tool(tools, name), call_spec(tools, call)


def parse_requires(text):
    """?requires= on the targets endpoint: a JSON object of lists of strings, as in a task spec."""
    if not text:
        return {}
    try:
        value = json.loads(text)
    except ValueError:
        raise ValueError("requires must be JSON, e.g. {\"devices\": [\"cuda\"]}") from None
    if not isinstance(value, dict) or not all(isinstance(v, list) and all(isinstance(x, str) for x in v) for v in value.values()):
        raise ValueError("requires must map names to lists of strings")
    return value


def targets(registry, pools, task, requires=None, own=None, call=None):
    """Every pool with an engine for task, this host's first: whether it is online (an engine there is and
    the pool dispatches), whether an engine there takes the call, and if none does, why not, from the
    closest engine: what of requires it lacks (missing) and every reason as text (reasons). call: a task
    spec (payload, ext, revision, inputs) to check against each engine's offer; without one only requires
    counts. offers lists each engine's offer facts and verdict. pools: the pool list from /api/pools (with
    host and paid on the gateway)."""
    entry = next((t for t in registry if t["task"] == task), None)
    info = {p["id"]: p for p in pools}
    found = {}
    for e in (entry or {}).get("engines", []):
        if e.get("pool"):
            found.setdefault(e["pool"], []).append(e)
    out = []
    for pool, engines in found.items():
        p = info.get(pool, {})
        verdicts = []
        for e in engines:
            offer = e.get("offer") or {"legacy": True, "facts": {}, "ext": {}}
            gaps = offers.lacking(e.get("capabilities") or {}, offer.get("facts") or {}, requires)
            why = [f"lacks {key} {', '.join(values)}" for key, values in gaps.items()]
            if call is not None:
                why += offers.reasons(task, offer, call)
            verdicts.append({"engine": e["engine"], "implementation": offer.get("implementation"), "facts": offer.get("facts") or {},
                             "output_class": offer.get("output_class"), "estimate": e.get("estimate"),
                             "fits": not why, "missing": gaps, "reasons": why})
        best = min(verdicts, key=lambda v: (len(v["reasons"]), (v["estimate"] or {}).get("typical", float("inf"))))
        out.append({"pool": pool, "host": p.get("host") or p.get("machine"), "paid": bool(p.get("paid") or "budget" in p.get("limits", {})),
                    "online": any(e["online"] for e in engines) and p.get("dispatching", not p.get("paused", False)),
                    "fits": not best["reasons"], "missing": best["missing"], "reasons": best["reasons"],
                    "output_class": best["output_class"], "estimate": best["estimate"],
                    "engines": [e["engine"] for e in engines], "offers": verdicts})
    return sorted(out, key=lambda t: (t["host"] != own, t["pool"]))


def with_choice(found, choice=False):
    """targets as they are, or with ?choice=1 {targets, choice}: whether "which tool, where" matters (offers.choice)."""
    return {"targets": found, "choice": offers.choice(found)} if choice else found


def _preview(data, mime):
    """An image the client can show the model: the original if small, otherwise a downscaled JPEG."""
    try:
        from PIL import Image
    except ImportError:
        return (data, mime) if len(data) <= PREVIEW_MAX_BYTES else None
    try:
        image = Image.open(io.BytesIO(data))
        if len(data) <= PREVIEW_MAX_BYTES and max(image.size) <= PREVIEW_MAX_SIDE and mime in ("image/png", "image/jpeg", "image/webp", "image/gif"):
            return data, mime
        image.thumbnail((PREVIEW_MAX_SIDE, PREVIEW_MAX_SIDE))
        out = io.BytesIO()
        image.convert("RGB").save(out, "JPEG", quality=85)
        return out.getvalue(), "image/jpeg"
    except Exception:
        return None


def shape_job(job, fetch, gateway=False):
    """Return (content blocks, structured job) for an MCP client. fetch(ref) returns a blob's bytes."""
    blocks = []
    if job.get("result"):
        for artifact in job["result"].get("artifacts", []):
            inline = artifact.pop("inline_base64", None)
            if not artifact.get("available"):
                continue
            mime = artifact.get("mime", "")
            if mime.startswith("image/"):
                data = base64.b64decode(inline) if inline else fetch(artifact["blob"])
                preview = _preview(data, mime)
                if preview:
                    blocks.append({"type": "image", "data": base64.b64encode(preview[0]).decode(), "mimeType": preview[1]})
                    artifact["preview"] = "attached" if preview[0] is data else "attached (downscaled)"
            elif (mime.startswith("text/") or mime in ("application/json", "application/x-ndjson")) and artifact.get("bytes", 0) <= TEXT_INLINE_MAX:
                data = base64.b64decode(inline) if inline else fetch(artifact["blob"])
                blocks.append({"type": "text", "text": f"[artifact {artifact['role']} ({mime})]\n" + data.decode("utf-8", "replace")})
    job = dict(job)
    job.pop("log", None)
    if job.get("task") and job.get("state") == "succeeded" and not job.get("acked"):
        job["next_steps"] = ("Call get_job with deliver_to (an absolute local folder) to receive verified copies, then ack_job."
                             if gateway else
                             "Copy each artifact with scp from its locations.ssh (or HTTP with a queue token), "
                             "verify it against the sha256 in its blob reference, then call ack_job.")
    return blocks, job

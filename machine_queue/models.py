from datetime import datetime
from typing import Literal
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

# Slots a profile (or an engine task's resources) takes from its job's pool. maintenance instead
# takes every slot of every pool on the pool's machine (store.job_needs); remote takes none.
PROFILES = {
    "video": {"gpu": 1},
    "audio": {"gpu": 1},
    "gpu": {"gpu": 1},
    "compile": {"cpu": 2},
    "background": {"cpu": 1},
    "maintenance": {},
}
# Typed pool limits. gpu/cpu are slots on a machine; concurrent caps jobs at once (every job in the
# pool takes one), for pools with no machine such as a cloud account; budget is US cents per calendar
# month (UTC): a job holds its cost cap while active and its reported cost (else its cap) once it ran.
LIMIT_TYPES = ("gpu", "cpu", "concurrent", "budget")
POOL_NAME = r"^[a-z0-9][a-z0-9-]{0,40}$"


def not_before_epoch(value):
    """A not_before timestamp (ISO-8601 with a UTC offset or Z) as UTC epoch seconds; None for none.
    A naive time is refused: the queue's machines may not share the caller's zone."""
    if value is None:
        return None
    try:
        when = datetime.fromisoformat(value)
    except (TypeError, ValueError):
        raise ValueError(f"not_before must be an ISO-8601 time with a UTC offset, e.g. 2000-01-01T14:45:00-05:00 "
                         f"or 2000-01-01T19:45:00Z; got {value!r}") from None
    if when.utcoffset() is None:
        raise ValueError(f"not_before needs a UTC offset or Z (got {value!r}, which has none), "
                         "e.g. 2000-01-01T14:45:00-05:00 or 2000-01-01T19:45:00Z")
    return when.timestamp()


def check_not_before(value):
    not_before_epoch(value)
    return value


class JobSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")
    version: Literal[1] = 1
    name: str = Field(min_length=1, max_length=200)
    purpose: str = Field(min_length=10, max_length=2000)
    pool: str | None = Field(default=None, pattern=POOL_NAME)
    profile: Literal["video", "audio", "gpu", "compile", "background", "maintenance"] = "gpu"
    kind: Literal["command", "comfy"] = "command"
    argv: list[str] = Field(default_factory=list, max_length=200)
    cwd: str | None = None
    workflow: dict | None = None
    priority: int = Field(default=0, ge=-1000, le=1000)
    timeout_seconds: int = Field(default=86400, ge=1, le=604800)
    output_timeout_seconds: int = Field(default=300, ge=5, le=3600)
    expected_outputs: list[str] = Field(default_factory=list, max_length=100)
    idempotency_key: str | None = Field(default=None, max_length=200)
    depends_on: list[str] = Field(default_factory=list, max_length=50)
    held: bool = False
    not_before: str | None = Field(default=None, max_length=64)  # do not dispatch before this time (ISO-8601 with offset)
    # "resume": the command picks up from its own saved state when started again with the same argv. The queue
    # asks it to stop before the machine shuts down (MQ_STOP_FILE, exit 75) and queues it again afterwards.
    restart: Literal["never", "resume"] = "never"

    _not_before = field_validator("not_before")(check_not_before)

    @model_validator(mode="after")
    def validate_payload(self):
        if self.kind == "command" and (not self.argv or not self.argv[0]):
            raise ValueError("command jobs require a nonempty argv array")
        if any("\x00" in arg for arg in self.argv):
            raise ValueError("argv may not contain NUL")
        if self.kind == "comfy" and (not self.workflow or self.profile not in {"gpu", "video", "audio"}):
            raise ValueError("ComfyUI jobs require an API workflow and a GPU profile")
        if self.kind == "comfy" and self.restart != "never":
            raise ValueError("restart=resume applies to command jobs only")
        return self


TASK_NAME = r"^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+@[1-9][0-9]{0,3}$"
BLOB_REF = r"^sha256:[0-9a-f]{64}$"
ENGINE_RESOURCES = ("video", "audio", "gpu", "compile", "background", "remote")


class Retention(BaseModel):
    model_config = ConfigDict(extra="forbid")
    mode: Literal["duration", "until_ack"] = "duration"
    seconds: int | None = Field(default=None, ge=0, le=31536000)
    max_seconds: int | None = Field(default=None, ge=0, le=31536000)

    @model_validator(mode="after")
    def validate_mode(self):
        if self.mode == "duration" and self.max_seconds is not None:
            raise ValueError("duration retention uses seconds, not max_seconds")
        if self.mode == "until_ack" and self.seconds is not None:
            raise ValueError("until_ack retention uses max_seconds, not seconds")
        return self


class TaskSpec(BaseModel):
    """Protocol v2 task job: a payload for whichever registered engine serves the task type."""
    model_config = ConfigDict(extra="forbid")
    version: Literal[2] = 2
    kind: Literal["task"] = "task"
    task: str = Field(pattern=TASK_NAME)
    name: str = Field(min_length=1, max_length=200)
    purpose: str = Field(min_length=10, max_length=2000)
    payload: dict = Field(default_factory=dict)
    ext: dict = Field(default_factory=dict, max_length=20)  # implementation extras, keyed by implementation (offers.py)
    revision: int | None = Field(default=None, ge=1, le=1000)  # the contract revision the call relies on
    inputs: dict[str, str] = Field(default_factory=dict, max_length=50)
    retention: Retention = Field(default_factory=Retention)
    priority_hint: int = Field(default=0, ge=-1000, le=1000)
    pool: str | None = Field(default=None, pattern=POOL_NAME)
    engine: str | None = None
    client_ref: str | None = Field(default=None, max_length=500)
    requires: dict[str, list[str]] = Field(default_factory=dict, max_length=20)
    cost_estimate_cents: int | None = Field(default=None, ge=0, le=10_000_000)
    cost_cap_cents: int | None = Field(default=None, ge=0, le=10_000_000)
    timeout_seconds: int = Field(default=86400, ge=1, le=604800)
    output_timeout_seconds: int = Field(default=300, ge=5, le=3600)
    idempotency_key: str | None = Field(default=None, max_length=200)
    depends_on: list[str] = Field(default_factory=list, max_length=50)
    held: bool = False
    not_before: str | None = Field(default=None, max_length=64)  # do not dispatch before this time (ISO-8601 with offset)
    # "resume": the command picks up from its own saved state when started again with the same argv. The queue
    # asks it to stop before the machine shuts down (MQ_STOP_FILE, exit 75) and queues it again afterwards.
    restart: Literal["never", "resume"] = "never"

    _not_before = field_validator("not_before")(check_not_before)

    @model_validator(mode="after")
    def validate_inputs(self):
        from .offers import check_ext
        check_ext(self.ext)
        if (self.cost_estimate_cents is None) != (self.cost_cap_cents is None):
            raise ValueError("give both cost_estimate_cents and cost_cap_cents, or neither")
        if self.cost_cap_cents is not None and self.cost_estimate_cents > self.cost_cap_cents:
            raise ValueError("cost_estimate_cents may not exceed cost_cap_cents")
        import re
        for key, values in self.requires.items():
            if not re.fullmatch(r"[a-z][a-z0-9_]{0,40}", key) or len(values) > 200 or any(not v or len(v) > 300 for v in values):
                raise ValueError(f"requires.{key}: lowercase key with up to 200 nonempty values")
        for name, ref in self.inputs.items():
            if not re.fullmatch(r"[A-Za-z0-9_.-]{1,100}", name):
                raise ValueError(f"invalid input name: {name!r}")
            if not re.fullmatch(BLOB_REF, ref):
                raise ValueError(f"input {name!r} must be a blob reference (sha256:<64 hex>)")
        return self


def parse_spec(data):
    """v1 manifests stay JobSpec; version 2 manifests are task jobs."""
    if not isinstance(data, dict):
        raise ValueError("job manifest must be a JSON object")
    return TaskSpec(**data) if data.get("version") == 2 else JobSpec(**data)


class Offer(BaseModel):
    """What one engine does of a task's contract (offers.py)."""
    model_config = ConfigDict(extra="forbid")
    implementation: str = Field(pattern=r"^[a-z0-9][a-z0-9_.-]{0,60}$")
    revision: int = Field(default=1, ge=1, le=1000)
    narrow: dict | None = None  # a JSON Schema the payload must also match
    ext: dict[str, int] = Field(default_factory=dict, max_length=20)  # ext keys it takes, with the newest v
    facts: dict = Field(default_factory=dict)  # device, accelerator, vram_gib, os, arch, provider
    inputs: list[str] | None = Field(default=None, max_length=50)  # the contract's input slots it takes (default all)
    # Offers with the same output class give the same output for the same call. Default: one per
    # implementation and device family (example-app/cuda); location-independent tools name a shared one.
    output_class: str | None = Field(default=None, pattern=r"^[a-z0-9][a-z0-9_./-]{0,100}$")

    @model_validator(mode="after")
    def validate_offer(self):
        from .offers import EXT_KEY, FACTS
        import re
        unknown = set(self.facts) - set(FACTS)
        if unknown:
            raise ValueError(f"unknown facts: {', '.join(sorted(unknown))}; offers state {', '.join(FACTS)}")
        if any(not re.fullmatch(EXT_KEY, k) or v < 1 for k, v in self.ext.items()):
            raise ValueError("offer ext maps lowercase implementation names to their newest version (>= 1)")
        return self


class TaskRegistration(BaseModel):
    model_config = ConfigDict(extra="forbid")
    task: str = Field(pattern=TASK_NAME)
    description: str = Field(min_length=1, max_length=4000)
    input_schema: dict | None = None  # without an offer: the payload schema; with one, the contract's is used
    output_schema: dict | None = None
    offer: Offer | None = None
    resources: Literal["video", "audio", "gpu", "compile", "background", "remote"]
    # What must be loaded to run it (e.g. "image", "video"). Tasks of one engine with the same stack run
    # back to back without a switch; omitted means the engine's single stack.
    stack: str | None = Field(default=None, pattern=r"^[a-z0-9][a-z0-9._-]{0,63}$")

    @model_validator(mode="after")
    def validate_offer(self):
        from .offers import contract
        if self.offer is not None and contract(self.task) is None:
            raise ValueError(f"{self.task}: no contract, so no offer; register an input_schema instead")
        if self.offer is None and self.input_schema is None:
            raise ValueError(f"{self.task}: give an input_schema, or an offer for its contract")
        return self


class RemoteBatching(BaseModel):
    model_config = ConfigDict(extra="forbid")
    implementation: str = Field(pattern=r"^[a-z0-9][a-z0-9_.-]{0,60}$")
    default_pipeline: str = Field(min_length=1, max_length=100)
    max_jobs: int = Field(default=3, ge=1, le=3)
    max_seconds: int = Field(default=120, ge=1, le=120)
    max_wait_seconds: int = Field(default=300, ge=1, le=300)


class EngineRegistration(BaseModel):
    model_config = ConfigDict(extra="forbid")
    version: str = Field(min_length=1, max_length=100)
    tasks: list[TaskRegistration] = Field(min_length=1, max_length=100)
    concurrency: int = Field(default=1, ge=1, le=64)
    pids: list[int] = Field(default_factory=list, max_length=64)
    keeps_stack: bool = False  # backend stays loaded after completion and supports release
    capabilities: dict = Field(default_factory=dict)
    remote_batching: RemoteBatching | None = None

    @model_validator(mode="after")
    def validate_tasks(self):
        from jsonschema import Draft202012Validator
        from jsonschema.exceptions import SchemaError
        names = [t.task for t in self.tasks]
        if self.remote_batching and (self.concurrency != 1 or any(t.resources != 'remote' for t in self.tasks)):
            raise ValueError('remote batching requires one concurrent remote task')
        if len(set(names)) != len(names):
            raise ValueError("a task type may be registered only once per engine")
        for t in self.tasks:
            for schema in (t.input_schema, t.output_schema, t.offer and t.offer.narrow):
                if schema is None:
                    continue
                try:
                    Draft202012Validator.check_schema(schema)
                except SchemaError as exc:
                    raise ValueError(f"{t.task}: invalid JSON Schema: {exc.message}") from None
        return self


class Artifact(BaseModel):
    model_config = ConfigDict(extra="allow")
    blob: str = Field(pattern=BLOB_REF)
    role: str = Field(min_length=1, max_length=100)
    mime: str = Field(min_length=1, max_length=200)


class TaskResult(BaseModel):
    model_config = ConfigDict(extra="allow")
    artifacts: list[Artifact] = Field(default_factory=list, max_length=500)
    cost_cents: int | None = Field(default=None, ge=0, le=10_000_000)  # what a paid job actually cost
    recipe: dict | None = None
    error: str | None = Field(default=None, max_length=20000)

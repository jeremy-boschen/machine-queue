import base64
import calendar
import contextlib
import hashlib
import json
import re
import secrets
import sqlite3
import threading
import time
import uuid
from pathlib import Path

from . import offers, scheduler
from .blobs import BlobStore
from .models import JobSpec, TaskSpec, EngineRegistration, TaskResult, PROFILES, LIMIT_TYPES, POOL_NAME, not_before_epoch

ACTIVE = ("running", "cancelling", "lost", "uncertain")
TERMINAL = ("succeeded", "failed", "cancelled")
MAX_RESTARTS = 3  # automatic restarts of a restart=resume job after shutdowns; then it fails for a person to look at
ESTIMATE_RUNS = 30  # recent succeeded runs an estimate is made from
ENGINE_ONLINE_SECONDS = 45
ENGINE_LOST_SECONDS = 30
WORKER_ONLINE_SECONDS = 20
RELEASE_RETRY_SECONDS = 60  # ask an idle engine again if its GPU is still held this long after it answered

DEFAULT_SETTINGS = {
    **scheduler.FAIR_DEFAULTS,
    "blob_dir": None,                         # default: blobs/ beside the database
    "blob_max_bytes": 2 * 1024 ** 3,
    "retention_max_seconds": 7 * 86400,
    "budget_free_percent": 50,
    "budget_max_bytes": 500 * 1024 ** 3,
    "inline_max_bytes": 256 * 1024,
    "upload_grace_seconds": 3600,
    "http_base": "http://127.0.0.1:8787",
    "ssh_target": None,                       # e.g. "operator@worker-gpu.example.internal"
}


def month_start(now=None):
    t = time.gmtime(now or time.time())
    return calendar.timegm((t.tm_year, t.tm_mon, 1, 0, 0, 0))


def job_needs(pools, pool, kind, cap=None):
    """Slots a job holds, by pool. kind is a v1 job's profile or its engine task's resources; cap is a
    paid job's cost cap, held against its pool's budget."""
    p = pools.get(pool)
    if p is None:
        return {}
    if kind == "maintenance":
        # Exclusive use of the machine: every slot of every pool on it.
        if not p["machine"]:
            return {pool: dict(p["limits"])}
        return {pid: dict(q["limits"]) for pid, q in pools.items() if q["machine"] == p["machine"]}
    need = dict(PROFILES.get(kind, {}))
    if "concurrent" in p["limits"]:
        need["concurrent"] = 1
    if "budget" in p["limits"]:
        # With the provider's actual spend (p["billed"]) a job is admitted while that is under the budget: no hold.
        need["budget"] = 0 if p.get("billed") is not None else cap or 0
    return {pool: need}


# Queued jobs whose not_before has come (or that have none); the others take no part in dispatch.
DUE = "(not_before IS NULL OR not_before<=?)"


def zone_name(t):
    """The local zone's abbreviation at t; Windows spells names out ("Eastern Daylight Time" -> "EDT")."""
    name = time.strftime("%Z", t)
    return "".join(w[0] for w in name.split()) if " " in name else name


def scheduled_reason(epoch, iso, now=None):
    """Why a job with a not_before still in the future is not starting, in the coordinator's local zone."""
    t, today = time.localtime(epoch), time.localtime(now or time.time())
    day = "" if t[:3] == today[:3] else time.strftime("%a %d %b ", t)
    return f"scheduled for {day}{time.strftime('%H:%M', t)} {zone_name(t)} ({iso})"


def fits(pools, used, needs):
    return all(used.get(pid, {}).get(k, 0) + v <= pools[pid]["limits"].get(k, 0)
               for pid, need in needs.items() for k, v in need.items())


def needs_gpu(needs):
    return any(need.get("gpu") for need in needs.values())


class Conflict(ValueError):
    pass


class Store:
    def __init__(self, path, settings=None):
        self.path = str(path)
        self.settings = {**DEFAULT_SETTINGS, **(settings or {})}
        self.blobs = BlobStore(self.settings["blob_dir"] or Path(path).parent / "blobs", self.settings["blob_max_bytes"])
        self._changed = threading.Condition()
        self.version = 0
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        with self.tx() as db:
            db.executescript('''
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT NOT NULL);
                INSERT OR IGNORE INTO settings VALUES('paused', 'false');
                CREATE TABLE IF NOT EXISTS tokens(hash TEXT PRIMARY KEY, name TEXT, role TEXT, machine TEXT);
                CREATE TABLE IF NOT EXISTS pairing(hash TEXT PRIMARY KEY, name TEXT, role TEXT, expires REAL);
                CREATE TABLE IF NOT EXISTS machines(id TEXT PRIMARY KEY, capacities TEXT, paused INTEGER DEFAULT 0,
                    seen REAL DEFAULT 0, report TEXT DEFAULT '{}');
                CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY, spec TEXT NOT NULL, state TEXT NOT NULL,
                    machine TEXT NOT NULL, priority INTEGER NOT NULL, created REAL, updated REAL,
                    owner TEXT, idem TEXT UNIQUE, lease TEXT, result TEXT, log TEXT DEFAULT '');
                CREATE INDEX IF NOT EXISTS queue_order ON jobs(state, priority DESC, created);
                CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY AUTOINCREMENT, at REAL, actor TEXT,
                    action TEXT, job TEXT, detail TEXT);
                CREATE TABLE IF NOT EXISTS engines(id TEXT PRIMARY KEY, machine TEXT, registration TEXT,
                    seen REAL DEFAULT 0, registered REAL);
                CREATE TABLE IF NOT EXISTS blobs(ref TEXT PRIMARY KEY, bytes INTEGER NOT NULL, created REAL NOT NULL,
                    uploader TEXT);
                CREATE TABLE IF NOT EXISTS job_blobs(job TEXT NOT NULL, role TEXT NOT NULL, name TEXT NOT NULL,
                    ref TEXT NOT NULL, PRIMARY KEY(job, role, name));
                CREATE INDEX IF NOT EXISTS job_blobs_ref ON job_blobs(ref);
                CREATE TABLE IF NOT EXISTS fair_pools(id TEXT PRIMARY KEY, state TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS pools(id TEXT PRIMARY KEY, machine TEXT, limits TEXT NOT NULL,
                    paused INTEGER DEFAULT 0);
            ''')
            columns = {r[1] for r in db.execute("PRAGMA table_info(jobs)")}
            # v2 columns; NULL task means a v1 job.
            for name, decl in (("task", "TEXT"), ("engine", "TEXT"), ("resources", "TEXT"), ("progress", "TEXT"),
                               ("finished", "REAL"), ("acked", "REAL"), ("expires", "REAL"), ("pruned", "INTEGER DEFAULT 0"),
                               ("pool", "TEXT"), ("started", "REAL"), ("waiting", "TEXT"),
                               ("fair_class", "TEXT"), ("fair_charged", "INTEGER DEFAULT 0"),
                               ("not_before", "REAL")):  # UTC epoch; NULL dispatches as soon as it can
                if name not in columns:
                    db.execute(f"ALTER TABLE jobs ADD COLUMN {name} {decl}")
            engine_columns = {r[1] for r in db.execute("PRAGMA table_info(engines)")}
            # release: JSON {for, by, at[, done, ok, detail]}, a request that this idle engine free the GPU.
            for name in ("pool", "release"):
                if name not in engine_columns:
                    db.execute(f"ALTER TABLE engines ADD COLUMN {name} TEXT")
            for e in db.execute("SELECT id,release FROM engines WHERE release IS NOT NULL").fetchall():
                request = json.loads(e["release"])
                if "token" not in request:
                    request.update(token=secrets.token_urlsafe(24), next_stack=None)
                    db.execute("UPDATE engines SET release=? WHERE id=?", (json.dumps(request), e["id"]))
            self._migrate_to_pools(db)

    def _migrate_to_pools(self, db):
        """Before pools, each machine carried its own cpu/gpu capacities. Give each such machine a GPU and
        a CPU pool and bind its jobs and engines to them, so active work keeps its reservations."""
        for m in db.execute("SELECT id,capacities FROM machines").fetchall():
            caps = json.loads(m["capacities"] or "{}")
            if not caps:
                continue
            made = {}
            for kind in ("gpu", "cpu"):
                if caps.get(kind):
                    made[kind] = f"{m['id']}-{kind}"
                    db.execute("INSERT OR IGNORE INTO pools(id,machine,limits) VALUES(?,?,?)",
                               (made[kind], m["id"], json.dumps({kind: caps[kind]})))
            for j in db.execute("SELECT id,spec,task,resources FROM jobs WHERE machine=? AND pool IS NULL", (m["id"],)).fetchall():
                kind = j["resources"] if j["task"] is not None else json.loads(j["spec"]).get("profile")
                if kind and kind != "remote":
                    db.execute("UPDATE jobs SET pool=? WHERE id=?",
                               (made.get("gpu" if PROFILES.get(kind, {}).get("gpu") else "cpu"), j["id"]))
            db.execute("UPDATE engines SET pool=? WHERE machine=? AND pool IS NULL", (made.get("gpu") or made.get("cpu"), m["id"]))
            db.execute("UPDATE machines SET capacities='{}' WHERE id=?", (m["id"],))

    @contextlib.contextmanager
    def tx(self):
        db = sqlite3.connect(self.path, timeout=15)
        db.row_factory = sqlite3.Row
        try:
            db.execute("BEGIN IMMEDIATE")
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    # -- change notification for long-poll claims ------------------------

    def bump(self):
        with self._changed:
            self.version += 1
            self._changed.notify_all()

    def wait_change(self, version, timeout):
        with self._changed:
            return self._changed.wait_for(lambda: self.version != version, timeout)

    def event(self, db, actor, action, job=None, detail=None):
        db.execute("INSERT INTO events(at,actor,action,job,detail) VALUES(?,?,?,?,?)",
                   (time.time(), actor, action, job, json.dumps(detail)))

    # -- credentials -----------------------------------------------------

    def token(self, name, role, machine=None):
        token = secrets.token_urlsafe(48)
        with self.tx() as db:
            db.execute("INSERT INTO tokens VALUES(?,?,?,?)", (hashlib.sha256(token.encode()).hexdigest(), name, role, machine))
        return token

    def authenticate(self, token):
        with self.tx() as db:
            row = db.execute("SELECT name,role,machine FROM tokens WHERE hash=?", (hashlib.sha256(token.encode()).hexdigest(),)).fetchone()
            return dict(row) if row else None

    def pair(self, name, role):
        code = secrets.token_urlsafe(32)
        with self.tx() as db:
            db.execute("DELETE FROM pairing WHERE expires<?", (time.time(),))
            db.execute("INSERT INTO pairing VALUES(?,?,?,?)", (hashlib.sha256(code.encode()).hexdigest(), name, role, time.time()+600))
            self.event(db, "local-console", "pairing-created", detail=name)
        return code

    def redeem(self, code):
        with self.tx() as db:
            digest = hashlib.sha256(code.encode()).hexdigest()
            r = db.execute("SELECT * FROM pairing WHERE hash=? AND expires>?", (digest, time.time())).fetchone()
            if not r:
                raise Conflict("Pairing link is invalid, expired, or already used")
            db.execute("DELETE FROM pairing WHERE hash=?", (digest,))
            token = secrets.token_urlsafe(48)
            db.execute("INSERT INTO tokens VALUES(?,?,?,NULL)", (hashlib.sha256(token.encode()).hexdigest(), r["name"], r["role"]))
            self.event(db, "local-console", "device-paired", detail=r["name"])
            return token

    def add_machine(self, name, slots=None):
        """A machine is a worker: it probes its GPU and runs v1 jobs. slots ({"gpu": 1, "cpu": 4}) also
        creates its standard pools, <name>-gpu and <name>-cpu."""
        slots = {k: v for k, v in (slots or {}).items() if v}
        if any(k not in ("gpu", "cpu") or not isinstance(v, int) or v < 1 for k, v in slots.items()):
            raise ValueError("slots must be positive gpu/cpu integers")
        with self.tx() as db:
            db.execute("INSERT INTO machines(id,capacities) VALUES(?,'{}')", (name,))
        for kind, count in slots.items():
            self.add_pool(f"{name}-{kind}", {kind: count}, name)

    def remove_machine(self, name):
        """Remove a machine, its pools and its worker credential. Refused while work or engines still use them."""
        with self.tx() as db:
            if not db.execute("SELECT 1 FROM machines WHERE id=?", (name,)).fetchone():
                raise KeyError("machine not found")
            pools = [r[0] for r in db.execute("SELECT id FROM pools WHERE machine=?", (name,))]
            marks = ",".join("?" * len(pools))
            if db.execute(f"SELECT 1 FROM jobs WHERE state NOT IN ('succeeded','failed','cancelled') AND (machine=? OR pool IN ({marks}))",
                          (name, *pools)).fetchone():
                raise Conflict("the machine has unfinished jobs; let them finish, cancel or reconcile them first")
            if db.execute(f"SELECT 1 FROM engines WHERE pool IN ({marks})", pools).fetchone():
                raise Conflict("engines still use its pools; remove them first")
            db.execute(f"DELETE FROM pools WHERE id IN ({marks})", pools)
            db.execute("DELETE FROM machines WHERE id=?", (name,))
            db.execute("DELETE FROM tokens WHERE role='worker' AND machine=?", (name,))
            self.event(db, "local-console", "machine-removed", detail={"machine": name, "pools": pools})
        self.bump()
        return pools

    def add_pool(self, name, limits, machine=None):
        """A named resource pool with typed limits; gpu/cpu slots belong to a machine."""
        if not re.fullmatch(POOL_NAME, name):
            raise ValueError("pool name must use lowercase letters, digits, hyphens")
        if not limits or any(k not in LIMIT_TYPES or type(v) is not int or v < 1 for k, v in limits.items()):
            raise ValueError("limits must be positive integers of types " + ", ".join(LIMIT_TYPES))
        if not machine and ({"gpu", "cpu"} & set(limits)):
            raise ValueError("gpu and cpu slots belong to a machine")
        if "budget" in limits and ({"gpu", "cpu"} & set(limits)):
            raise ValueError("a budget belongs to a pool with no machine slots (a cloud account)")
        with self.tx() as db:
            if machine and not db.execute("SELECT 1 FROM machines WHERE id=?", (machine,)).fetchone():
                raise ValueError("unknown machine; enroll it first")
            db.execute("INSERT INTO pools(id,machine,limits) VALUES(?,?,?)", (name, machine, json.dumps(limits)))
            self.event(db, "local-console", "pool-added", detail={"pool": name, "machine": machine, "limits": limits})
        self.bump()

    def pools(self):
        """Every pool with its limits, slots in use and pause state (cheap; the gateway polls it)."""
        with self.tx() as db:
            pools = self._pools(db)
            used = self._used(db, pools)
            paused = db.execute("SELECT value FROM settings WHERE key='paused'").fetchone()[0] == "true"
            machines = {r["id"]: r for r in db.execute("SELECT id,paused,seen FROM machines")}
        now = time.time()
        return [{"id": pid, **p, "used": used.get(pid, {}),
                 "dispatching": not (paused or p["paused"] or (p["machine"] and (machines[p["machine"]]["paused"]
                                                                                 or now - machines[p["machine"]]["seen"] > 20)))}
                for pid, p in sorted(pools.items())]

    def _pools(self, db):
        pools = {r["id"]: {"machine": r["machine"], "limits": json.loads(r["limits"]), "paused": bool(r["paused"])}
                 for r in db.execute("SELECT * FROM pools")}
        for pid, p in pools.items():
            if "budget" in p["limits"]:
                p["billed"] = self._billed(pid)
        return pools

    def _default_pool(self, pools, profile):
        """A v1 job that names no pool goes to the only machine pool with the slots its profile takes."""
        kind = "gpu" if PROFILES[profile].get("gpu") else "cpu"
        found = sorted(pid for pid, p in pools.items() if p["machine"] and kind in p["limits"])
        if len(found) != 1:
            raise ValueError(f"name a pool for this {profile} job" + (": " + ", ".join(found) if found else f"; no pool has {kind} slots"))
        return found[0]

    # -- engines ---------------------------------------------------------

    def add_engine(self, name, pool=None):
        """Local-console enrollment. pool is what its tasks reserve from; None for remote-only engines."""
        with self.tx() as db:
            p = self._pools(db).get(pool) if pool else None
            if pool and not p:
                raise ValueError("unknown pool; add it first")
            machine = p and p["machine"]
            db.execute("INSERT INTO engines(id,machine,pool) VALUES(?,?,?)", (name, machine, pool))
            self.event(db, "local-console", "engine-enrolled", detail={"engine": name, "pool": pool})

    def remove_engine(self, name):
        with self.tx() as db:
            if db.execute("SELECT 1 FROM jobs WHERE engine=? AND state IN ('running','cancelling','lost','uncertain')", (name,)).fetchone():
                raise Conflict("engine has active jobs; let them finish or reconcile them first")
            if not db.execute("DELETE FROM engines WHERE id=?", (name,)).rowcount:
                raise KeyError("engine not found")
            db.execute("DELETE FROM tokens WHERE role='engine' AND machine=?", (name,))
            self.event(db, "local-console", "engine-removed", detail=name)
        self.bump()

    def register_engine(self, engine, registration: EngineRegistration):
        reg = registration.model_dump()
        with self.tx() as db:
            e = db.execute("SELECT * FROM engines WHERE id=?", (engine,)).fetchone()
            if not e:
                raise KeyError("engine not enrolled")
            pool = self._pools(db).get(e["pool"]) if e["pool"] else None
            for t in reg["tasks"]:
                if t["resources"] != "remote":
                    if pool is None or not pool["machine"]:
                        raise ValueError(f"{t['task']}: local resources need an engine enrolled with a machine's pool")
                    if any(pool["limits"].get(k, 0) < v for k, v in PROFILES[t["resources"]].items()):
                        raise ValueError(f"{t['task']}: pool {e['pool']} cannot satisfy {t['resources']}")
            now = time.time()
            db.execute("UPDATE engines SET registration=?,seen=?,registered=? WHERE id=?", (json.dumps(reg), now, now, engine))
            self.event(db, f"engine:{engine}", "register", detail={"version": reg["version"], "tasks": [t["task"] for t in reg["tasks"]]})
        self.bump()

    def _estimate(self, db, task, engine):
        """Run time of task on engine from its last succeeded runs, newest weighted most."""
        runs = [r[0] for r in db.execute("SELECT finished-started FROM jobs WHERE task=? AND engine=? AND state='succeeded' "
                                         "AND started IS NOT NULL AND finished IS NOT NULL ORDER BY finished DESC LIMIT ?",
                                         (task, engine, ESTIMATE_RUNS))]
        return offers.estimate(runs)

    def registry(self):
        with self.tx() as db:
            return self._registry(db)

    def unserved(self, tasks):
        """Those of tasks with a queued job and no online engine registered for them (on-demand engines start on this)."""
        tasks = list(tasks)
        if not tasks:
            return set()
        now = time.time()
        with self.tx() as db:
            waiting = {r["task"] for r in db.execute(
                f"SELECT DISTINCT task FROM jobs WHERE state='queued' AND task IN ({','.join('?' * len(tasks))})", tasks)}
            if not waiting:
                return set()
            served = set()
            for e in db.execute("SELECT registration, seen FROM engines WHERE registration IS NOT NULL"):
                if now - e["seen"] < ENGINE_ONLINE_SECONDS:
                    served |= {t["task"] for t in json.loads(e["registration"])["tasks"]}
        return waiting - served

    def _registry(self, db):
        """Every registered task: its contract (when one exists and an engine offers it) and each engine's
        offer. The tool's input schema is the contract's, else the first engine's own."""
        now = time.time()
        tasks = {}
        for e in db.execute("SELECT * FROM engines WHERE registration IS NOT NULL ORDER BY id"):
            reg = json.loads(e["registration"])
            for t in reg["tasks"]:
                entry = tasks.setdefault(t["task"], {"task": t["task"], "description": t["description"],
                                                     "input_schema": t.get("input_schema"), "output_schema": t.get("output_schema"),
                                                     "engines": []})
                c = offers.contract(t["task"])
                if t.get("offer") and c and "contract" not in entry:
                    entry.update(description=c["description"], input_schema=c["input_schema"],
                                 contract={"revision": c["revision"], "inputs": c.get("inputs", {}), "outputs": c.get("outputs", {})})
                offer = offers.normalize(t["task"], t, reg.get("capabilities") or {})
                offer["output_class"] = offers.output_class(offer, e["id"], e["pool"])
                entry["engines"].append({"engine": e["id"], "pool": e["pool"], "resources": t["resources"],
                                         "online": now - e["seen"] < ENGINE_ONLINE_SECONDS, "version": reg["version"],
                                         "capabilities": reg.get("capabilities") or {}, "offer": offer,
                                         "estimate": self._estimate(db, t["task"], e["id"])})
        for entry in tasks.values():
            if entry["input_schema"] is None:  # offers only, but no contract file here
                entry["input_schema"] = {"type": "object"}
        return [tasks[k] for k in sorted(tasks)]

    # -- jobs ------------------------------------------------------------

    def job(self, row):
        if row is None:
            raise KeyError("job not found")
        d = dict(row)
        d["spec"] = json.loads(d["spec"])
        d["result"] = json.loads(d["result"]) if d["result"] else None
        d.pop("lease", None)
        stored = d.pop("progress", None)
        d["progress"] = json.loads(stored) if stored else None
        if d["progress"] is None:
            for line in reversed(d["log"].splitlines()):
                try:
                    event = json.loads(line)
                    if isinstance(event, dict) and event.get("mq") == "progress":
                        d["progress"] = event
                        break
                except (ValueError, TypeError):
                    pass
        if d["state"] != "queued":
            d["waiting"] = None
        if d["state"] in ("queued", "held") and d["not_before"] and d["not_before"] > time.time():
            reason = scheduled_reason(d["not_before"], d["spec"].get("not_before"))
            d["waiting"] = reason if d["state"] == "queued" else "held until resumed; then " + reason
        if d.get("task") is None:
            for key in ("task", "engine", "resources", "finished", "acked", "expires", "pruned"):
                d.pop(key, None)
        else:
            d["pruned"] = bool(d["pruned"])
        return d

    def submit(self, spec, actor):
        if isinstance(spec, TaskSpec):
            return self._submit_task(spec, actor)
        payload = spec.model_dump_json()
        with self.tx() as db:
            if spec.idempotency_key:
                old = db.execute("SELECT * FROM jobs WHERE idem=?", (spec.idempotency_key,)).fetchone()
                if old:
                    if old["spec"] != payload:
                        raise Conflict("idempotency key already used with a different payload")
                    return self.job(old)
            pools = self._pools(db)
            pool = spec.pool or self._default_pool(pools, spec.profile)
            p = pools.get(pool)
            if not p:
                raise ValueError("unknown pool")
            if not p["machine"]:
                raise ValueError(f"pool {pool} has no machine to run v1 jobs")
            if any(p["limits"].get(k, 0) < v for k, v in PROFILES[spec.profile].items()):
                raise ValueError(f"pool {pool} cannot satisfy the {spec.profile} profile")
            for dep in spec.depends_on:
                if not db.execute("SELECT 1 FROM jobs WHERE id=?", (dep,)).fetchone():
                    raise ValueError(f"unknown dependency: {dep}")
            jid, now = str(uuid.uuid4()), time.time()
            db.execute("INSERT INTO jobs(id,spec,state,machine,pool,priority,created,updated,owner,idem,not_before) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                       (jid, payload, "held" if spec.held else "queued", p["machine"], pool, spec.priority, now, now, actor,
                        spec.idempotency_key, not_before_epoch(spec.not_before)))
            self.event(db, actor, "submit", jid)
            job = self.job(db.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone())
        self.bump()
        return job

    def _submit_task(self, spec: TaskSpec, actor):
        payload = spec.model_dump_json()
        with self.tx() as db:
            if spec.idempotency_key:
                old = db.execute("SELECT * FROM jobs WHERE idem=?", (spec.idempotency_key,)).fetchone()
                if old:
                    if old["spec"] != payload:
                        raise Conflict("idempotency key already used with a different payload")
                    return self.job(old)
            for name, ref in spec.inputs.items():
                if not db.execute("SELECT 1 FROM blobs WHERE ref=?", (ref,)).fetchone():
                    raise ValueError(f"input {name!r} refers to a blob that has not been uploaded: {ref}")
            pool = self._pools(db).get(spec.pool) if spec.pool else None
            if spec.pool and not pool:
                raise ValueError("unknown pool")
            if pool and "budget" in pool["limits"]:
                # No agent caps; the provider's spending limit governs. A given cap still has to fit.
                if spec.cost_cap_cents is not None and spec.cost_cap_cents > pool["limits"]["budget"]:
                    raise ValueError(f"cost cap {spec.cost_cap_cents} exceeds pool {spec.pool}'s monthly budget of {pool['limits']['budget']} cents")
            if spec.engine and not db.execute("SELECT 1 FROM engines WHERE id=?", (spec.engine,)).fetchone():
                raise ValueError("unknown engine")
            entry = next((t for t in self._registry(db) if t["task"] == spec.task), None)
            engines = [e for e in (entry or {}).get("engines", []) if not spec.pool or e["pool"] == spec.pool]
            call = spec.model_dump()
            fit = {e["engine"]: offers.reasons(spec.task, e["offer"], call) for e in engines}
            if fit and all(fit.values()):
                raise ValueError(f"no engine{' in ' + spec.pool if spec.pool else ''} can take this {spec.task} call: "
                                 + " | ".join(f"{name}: " + "; ".join(why) for name, why in fit.items()))
            validated = bool(fit)
            for dep in spec.depends_on:
                if not db.execute("SELECT 1 FROM jobs WHERE id=?", (dep,)).fetchone():
                    raise ValueError(f"unknown dependency: {dep}")
            jid, now = str(uuid.uuid4()), time.time()
            # priority_hint is advisory only; the priority column is the operator's reorder control.
            db.execute("INSERT INTO jobs(id,spec,state,machine,pool,priority,created,updated,owner,idem,task,not_before) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                       (jid, payload, "held" if spec.held else "queued", "", spec.pool, 0, now, now, actor,
                        spec.idempotency_key, spec.task, not_before_epoch(spec.not_before)))
            for name, ref in spec.inputs.items():
                db.execute("INSERT INTO job_blobs VALUES(?,?,?,?)", (jid, "input", name, ref))
            self.event(db, actor, "submit", jid, {"task": spec.task, "validated": validated})
            job = self.job(db.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone())
        self.bump()
        return job

    def snapshot(self):
        now = time.time()
        with self.tx() as db:
            engines = []
            pid_owner = {}
            for row in db.execute("SELECT * FROM engines ORDER BY id"):
                reg = json.loads(row["registration"]) if row["registration"] else None
                engines.append({"id": row["id"], "pool": row["pool"], "machine": row["machine"], "online": now - row["seen"] < ENGINE_ONLINE_SECONDS,
                                "seen": row["seen"], "version": reg and reg["version"], "concurrency": reg and reg["concurrency"],
                                "tasks": [{"task": t["task"], "resources": t["resources"]} for t in (reg or {}).get("tasks", [])],
                                "release": json.loads(row["release"]) if row["release"] else None,
                                "active": db.execute("SELECT COUNT(*) FROM jobs WHERE engine=? AND state IN ('running','cancelling','lost','uncertain')", (row["id"],)).fetchone()[0]})
                for pid in (reg or {}).get("pids", []):
                    pid_owner[(row["machine"], pid)] = row["id"]
            machines = []
            for row in db.execute("SELECT * FROM machines ORDER BY id"):
                m = dict(row)
                m.pop("capacities")
                m["report"] = json.loads(m["report"])
                m["online"] = now - m["seen"] < 20
                for context in m["report"].get("gpu_contexts", []):
                    owner = pid_owner.get((m["id"], context.get("pid")))
                    if owner:
                        context["engine"] = owner
                m["gpu_held_warm_by"] = sorted({c["engine"] for c in m["report"].get("gpu_contexts", []) if c.get("engine")})
                machines.append(m)
            pools = self._pools(db)
            used = self._used(db, pools)
            pool_list = [{"id": pid, **p, "used": used.get(pid, {})} for pid, p in sorted(pools.items())]
            return {"paused": json.loads(db.execute("SELECT value FROM settings WHERE key='paused'").fetchone()[0]),
                    "pools": pool_list, "machines": machines, "engines": engines, "profiles": PROFILES,
                    "jobs": [self.summary(r) for r in db.execute("SELECT * FROM jobs ORDER BY created DESC LIMIT 500")],
                    "events": [dict(r) for r in db.execute("SELECT * FROM events ORDER BY seq DESC LIMIT 80")]}

    def summary(self, row):
        job = self.job(row)
        job.pop("log")
        job.pop("result")
        job["spec"].pop("workflow", None)
        job["spec"].pop("payload", None)
        return job

    def get(self, jid):
        with self.tx() as db:
            job = self.job(db.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone())
        return self.decorate(job)

    def decorate(self, job):
        """Add download locations and small inline content to a task job's artifacts."""
        if job.get("task") is None or not job.get("result"):
            return job
        s = self.settings
        for artifact in job["result"].get("artifacts", []):
            ref = artifact["blob"]
            path = self.blobs.path(ref)
            present = not job["pruned"] and path.is_file()
            artifact["available"] = present
            if not present:
                continue
            artifact["bytes"] = path.stat().st_size
            locations = {"http": f"{s['http_base'].rstrip('/')}/api/blobs/{ref}"}
            if s["ssh_target"]:
                locations["ssh"] = f"{s['ssh_target']}:{path.resolve().as_posix()}"
            artifact["locations"] = locations
            if artifact["bytes"] <= s["inline_max_bytes"]:
                artifact["inline_base64"] = base64.b64encode(self.blobs.read(ref)).decode()
        return job

    def control(self, jid, action, actor, priority=None):
        with self.tx() as db:
            row = db.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone()
            if not row:
                raise KeyError("job not found")
            state = row["state"]
            if action == "hold" and state == "queued":
                state = "held"
            elif action == "resume" and state == "held":
                state = "queued"
            elif action == "cancel" and state in ("queued", "held"):
                state = "cancelled"
            elif action == "cancel" and state in ACTIVE:
                state = "cancelling"
            elif action == "priority" and state in ("queued", "held") and isinstance(priority, int) and -1000 <= priority <= 1000:
                db.execute("UPDATE jobs SET priority=? WHERE id=?", (priority, jid))
            else:
                raise Conflict(f"cannot {action} a {state} job")
            db.execute("UPDATE jobs SET state=?,updated=? WHERE id=?", (state, time.time(), jid))
            if state == "cancelled" and row["task"] is not None:
                db.execute("UPDATE jobs SET finished=? WHERE id=?", (time.time(), jid))
            pools = self._pools(db)
            self._fair_plan(db, pools, self._used(db, pools))
            self.event(db, actor, action, jid, priority)
        self.bump()
        return self.get(jid)

    def pause(self, paused, actor, machine=None, pool=None):
        with self.tx() as db:
            if pool:
                if not db.execute("UPDATE pools SET paused=? WHERE id=?", (int(paused), pool)).rowcount:
                    raise KeyError("pool not found")
            elif machine:
                if not db.execute("UPDATE machines SET paused=? WHERE id=?", (int(paused), machine)).rowcount:
                    raise KeyError("machine not found")
            else:
                db.execute("UPDATE settings SET value=? WHERE key='paused'", (json.dumps(paused),))
            pools = self._pools(db)
            self._fair_plan(db, pools, self._used(db, pools))
            self.event(db, actor, "pause" if paused else "resume", detail=pool or machine or "all")
        self.bump()

    # -- v1 workers ------------------------------------------------------

    def heartbeat(self, machine, report):
        with self.tx() as db:
            pools = self._pools(db)
            self._fair_plan(db, pools, self._used(db, pools))
            if not db.execute("UPDATE machines SET seen=?,report=? WHERE id=?", (time.time(), json.dumps(report), machine)).rowcount:
                raise KeyError("machine not enrolled")
            self._settle_releases(db)
            states = {r["id"]: r["state"] for r in db.execute("SELECT id,state FROM jobs WHERE machine=? AND task IS NULL AND state IN ('running','cancelling','lost','uncertain')", (machine,))}
        self.bump()  # a fresh probe may unblock the GPU for a waiting engine
        return states

    def _billed(self, pool):
        """This month's actual spend in cents for a paid pool, written by its controller from the provider's
        billing API (data/billing/<pool>.json), or None when there is no figure for this month."""
        try:
            figures = json.loads((Path(self.path).parent / "billing" / f"{pool}.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        return int(figures["spent_cents"]) if figures.get("month") == time.strftime("%Y-%m", time.gmtime()) else None

    def _used(self, db, pools):
        """Slots held by every active job, by pool. Lost, uncertain and cancelling jobs keep theirs. A budget
        is the provider's actual spend this month when its controller has reported one (no holds); otherwise
        each job that ran at its reported cost, else its cap, plus active jobs' caps."""
        used = {}
        for r in db.execute("SELECT spec,task,resources,pool FROM jobs WHERE state IN ('running','cancelling','lost','uncertain')"):
            spec = json.loads(r["spec"])
            kind = r["resources"] if r["task"] is not None else spec["profile"]
            for pid, need in job_needs(pools, r["pool"], kind, spec.get("cost_cap_cents")).items():
                held = used.setdefault(pid, {})
                for k, v in need.items():
                    held[k] = held.get(k, 0) + v
        budgets = [pid for pid, p in pools.items() if "budget" in p["limits"]]
        for pid in list(budgets):
            if pools[pid].get("billed") is not None:
                used.setdefault(pid, {})["budget"] = pools[pid]["billed"]
                budgets.remove(pid)
        if budgets:
            marks = ",".join("?" * len(budgets))
            for r in db.execute(f"SELECT pool,spec,result FROM jobs WHERE pool IN ({marks}) AND engine IS NOT NULL "
                                f"AND state IN ('succeeded','failed','cancelled') AND finished>=?", (*budgets, month_start())):
                result = json.loads(r["result"]) if r["result"] else {}
                cost = result.get("cost_cents")
                held = used.setdefault(r["pool"], {})
                held["budget"] = held.get("budget", 0) + (cost if isinstance(cost, int) else json.loads(r["spec"]).get("cost_cap_cents") or 0)
        return used

    def _deps_met(self, db, spec):
        return all(db.execute("SELECT state FROM jobs WHERE id=?", (d,)).fetchone()[0] == "succeeded" for d in spec["depends_on"])

    # -- waiting reasons and GPU handoff ----------------------------------

    def _wait(self, db, row, reason):
        """Record why a queued job is not starting; written only when the reason changes."""
        if row["waiting"] != reason:
            db.execute("UPDATE jobs SET waiting=? WHERE id=?", (reason, row["id"]))

    def _slots_reason(self, pools, used, needs):
        full = [f"{pid} full ({k} {used.get(pid, {}).get(k, 0)}/{pools[pid]['limits'].get(k, 0)} in use)"
                for pid, need in needs.items() for k, v in need.items()
                if used.get(pid, {}).get(k, 0) + v > pools[pid]["limits"].get(k, 0)]
        return "; ".join(full)

    def _requester_online(self, db, by, now):
        kind, _, name = by.partition(":")
        if kind == "engine":
            r = db.execute("SELECT seen FROM engines WHERE id=?", (name,)).fetchone()
            return bool(r) and now - r["seen"] < ENGINE_ONLINE_SECONDS
        r = db.execute("SELECT seen FROM machines WHERE id=?", (name,)).fetchone()
        return bool(r) and now - r["seen"] <= WORKER_ONLINE_SECONDS

    def _settle_releases(self, db):
        """Drop release requests whose waiting job is no longer queued or whose requester went away, so a
        stale handoff never holds the owning engine back."""
        now = time.time()
        for e in db.execute("SELECT id,release FROM engines WHERE release IS NOT NULL").fetchall():
            r = json.loads(e["release"])
            job = db.execute("SELECT state FROM jobs WHERE id=?", (r["for"],)).fetchone()
            if not job or job["state"] != "queued" or not self._requester_online(db, r["by"], now):
                db.execute("UPDATE engines SET release=NULL WHERE id=?", (e["id"],))

    def _gpu_wait(self, db, machine, report, own_pids, row, by):
        """None when the GPU is free for this claimant, else why not. A missing probe blocks; the claimant's own
        GPU contexts (own_pids) do not, and neither do contexts no registered engine owns: only the queue's own
        use of the GPU counts, whatever else is on the machine. GPU contexts that belong only to idle,
        online engines are handed off: each owner is asked to release them, and is asked again only after
        RELEASE_RETRY_SECONDS if its answer did not free the GPU. Nothing outside the queue is touched."""
        now = time.time()
        asked = set()
        try:
            if "gpu_blockers" not in report:
                return f"waiting for {machine}'s GPU probe"
            if report["gpu_blockers"]:
                return f"GPU on {machine} busy: " + "; ".join(report["gpu_blockers"])
            owners = {}
            for e in db.execute("SELECT * FROM engines WHERE machine=? AND registration IS NOT NULL", (machine,)):
                for pid in json.loads(e["registration"]).get("pids", []):
                    owners[pid] = e
            foreign = [c for c in report.get("gpu_contexts", []) if c.get("pid") not in own_pids and c.get("pid") in owners]
            if not foreign:
                return None
            reasons = []
            for e in {owners[c["pid"]]["id"]: owners[c["pid"]] for c in foreign}.values():
                if db.execute("SELECT 1 FROM jobs WHERE engine=? AND state IN ('running','cancelling','lost','uncertain')", (e["id"],)).fetchone():
                    reasons.append(f"GPU held by {e['id']}'s active job")
                elif now - e["seen"] >= ENGINE_ONLINE_SECONDS:
                    reasons.append(f"GPU held warm by {e['id']}, which is offline; restart it or free its backend")
                else:
                    asked.add(e["id"])
                    reasons.append(self._request_release(db, e, row["id"], by, now))
            return "; ".join(reasons)
        finally:
            # This job's other requests no longer apply (the GPU freed up, or something else now blocks it).
            for e in db.execute("SELECT id,release FROM engines WHERE release IS NOT NULL").fetchall():
                if e["id"] not in asked and json.loads(e["release"])["for"] == row["id"]:
                    db.execute("UPDATE engines SET release=NULL WHERE id=?", (e["id"],))

    def _request_release(self, db, e, jid, by, now, next_stack=None):
        r = json.loads(e["release"]) if e["release"] else None
        if r and (r["for"] != jid or r.get("next_stack") != next_stack):
            r = None  # a changed coordinator choice replaces the request with a new fenced token
        if r is None or (r.get("done") and now - r["done"] > RELEASE_RETRY_SECONDS):
            r = {"for": jid, "by": by, "at": now, "token": secrets.token_urlsafe(24), "next_stack": next_stack}
            db.execute("UPDATE engines SET release=? WHERE id=?", (json.dumps(r), e["id"]))
            self.event(db, "scheduler", "release-requested", jid, {"engine": e["id"], "for": by})
        asked = time.strftime("%H:%M:%S", time.localtime(r["at"]))
        if not r.get("done"):
            return f"GPU held warm by {e['id']}; asked it to release at {asked}"
        if r["ok"]:
            return f"GPU held warm by {e['id']}; it released at {asked} but the GPU probe still shows its process"
        return f"GPU held warm by {e['id']}; it could not release ({r.get('detail') or 'no reason given'})"

    # -- durable GPU fair scheduling -------------------------------------

    def _fair_state(self, db, pool):
        row = db.execute("SELECT state FROM fair_pools WHERE id=?", (pool,)).fetchone()
        return {**scheduler.empty_state(), **json.loads(row[0])} if row else scheduler.empty_state()

    def _fair_save(self, db, pool, state):
        db.execute("INSERT INTO fair_pools VALUES(?,?) ON CONFLICT(id) DO UPDATE SET state=excluded.state",
                   (pool, json.dumps(state)))

    def _fair_plan(self, db, pools, used):
        """Choose across all live claimants, never just the engine polling fastest.

        Eligibility age counts ready time, including time awaiting occupied slots, but not
        holds, missing dependencies, a not_before still to come, offline engines or paused pools.
        No job is preempted.
        """
        now = time.time()
        if db.execute("SELECT value FROM settings WHERE key='paused'").fetchone()[0] == "true":
            for row in db.execute("SELECT id,state FROM fair_pools").fetchall():
                state = json.loads(row["state"])
                state["ready"], state["selected"] = {}, None
                self._fair_save(db, row["id"], state)
            return {}
        machines = {r["id"]: r for r in db.execute("SELECT * FROM machines")}
        engines = []
        for e in db.execute("SELECT * FROM engines WHERE registration IS NOT NULL ORDER BY id"):
            if now - e["seen"] < ENGINE_ONLINE_SECONDS:
                engines.append((e, json.loads(e["registration"])))
        candidates = {pid: [] for pid, p in pools.items() if p["limits"].get("gpu")}
        managed, active_by = {}, {}   # per pool / engine: the same for every queued job in this plan
        for row in db.execute(f"SELECT rowid AS queue_seq,* FROM jobs WHERE state='queued' AND {DUE} ORDER BY created,rowid", (now,)).fetchall():
            spec = json.loads(row["spec"])
            if not self._deps_met(db, spec):
                continue
            choices = []
            if row["task"] is None:
                pids = [row["pool"]]
                if spec["profile"] == "maintenance":
                    pids = [pid for pid, p in pools.items() if p["machine"] == row["machine"] and p["limits"].get("gpu")]
                for pid in pids:
                    choices.append((None, pid, spec["profile"], 'worker:' + row["machine"], None, None))
            else:
                for e, reg in engines:
                    if spec.get("pool") and spec["pool"] != e["pool"]:
                        continue
                    if spec.get("engine") and spec["engine"] != e["id"]:
                        continue
                    for task in reg["tasks"]:
                        if task["task"] != row["task"]:
                            continue
                        offer = offers.normalize(row["task"], task, reg.get("capabilities") or {})
                        if offers.lacking(reg.get("capabilities") or {}, offer["facts"], spec.get("requires")) or offers.reasons(row["task"], offer, spec):
                            continue
                        stack = task.get("stack") or row["task"].split(".")[0]
                        choices.append((e["id"], e["pool"], task["resources"], 'engine:' + e["id"], stack, reg))
            for engine, pid, resource, by, stack, reg in choices:
                if pid not in candidates:
                    continue
                pool = pools[pid]
                machine = machines.get(pool["machine"])
                if pool["paused"] or not machine or machine["paused"] or now - machine["seen"] > WORKER_ONLINE_SECONDS:
                    continue
                if "budget" in pool["limits"] and spec.get("pool") != pid:
                    continue
                needs = job_needs(pools, pid, resource, spec.get("cost_cap_cents"))
                if not needs_gpu(needs) or not fits(pools, {}, needs) or any(pools[p]["paused"] for p in needs):
                    continue
                report = json.loads(machine["report"])
                blockers = report.get("gpu_blockers")
                # A probe taken during a just-finished managed render is stale until the
                # next worker report. Do not erase wait credit in that handoff interval.
                if pid not in managed:
                    managed[pid] = db.execute(
                        "SELECT 1 FROM jobs WHERE pool=? AND fair_class IS NOT NULL AND started<=? "
                        "AND finished>=? LIMIT 1", (pid, machine["seen"], machine["seen"])).fetchone()
                recently_managed = managed[pid]
                managed_busy = ((used.get(pid, {}).get("gpu", 0) > 0 or recently_managed) and blockers
                                and all(b == "ComfyUI has running or pending work" for b in blockers))
                if blockers is None or (blockers and not managed_busy):
                    continue
                if engine and engine not in active_by:
                    active_by[engine] = db.execute("SELECT COUNT(*) FROM jobs WHERE engine=? AND state IN ('running','cancelling','lost','uncertain')", (engine,)).fetchone()[0]
                active = active_by.get(engine, 0)
                available = fits(pools, used, needs) and (not reg or active < reg["concurrency"])
                cls = f"{engine}:{stack}" if engine else f"worker:{resource}"
                candidates[pid].append({"id": row["id"], "priority": row["priority"], "created": row["created"],
                                        "cls": cls, "engine": engine, "stack": stack, "by": by, "sequence": row["queue_seq"],
                                        "available": available})
        winners = {}
        for pid, entries in candidates.items():
            state = self._fair_state(db, pid)
            state["ready"] = {e["id"]: state["ready"].get(e["id"], now) for e in entries}
            available = [e for e in entries if e["available"]]
            ranked = scheduler.order(available, state, self.settings, now, warm=state["warm"])
            state["selected"] = ranked[0] if ranked else None
            self._fair_save(db, pid, state)
            if ranked:
                winners[pid] = ranked[0]
        return winners

    def _fair_gate(self, db, row, engine, pools, winners):
        """winners: this claim's one _fair_plan. Nothing it reads changes until a job starts, which ends the claim."""
        if engine:
            pids = [db.execute("SELECT pool FROM engines WHERE id=?", (engine,)).fetchone()[0]]
        else:
            pids = [pid for pid, needs in job_needs(pools, row["pool"], json.loads(row["spec"])["profile"]).items() if needs.get("gpu")]
        for pid in pids:
            winner = winners.get(pid)
            if not winner or (winner["id"], winner["engine"]) != (row["id"], engine):
                if winner:
                    self._wait(db, row, f"fair scheduling: {pid} selected job {winner['id']} ({winner['cls']})")
                return False
            state = self._fair_state(db, pid)
            if engine:
                own = db.execute("SELECT release FROM engines WHERE id=?", (engine,)).fetchone()[0]
                if own and not json.loads(own).get("done"):
                    self._wait(db, row, "waiting for this engine's stack release to finish")
                    return False
            owner = state["warm_engine"]
            if owner and state["warm"] != winner["cls"]:
                previous = db.execute("SELECT * FROM engines WHERE id=?", (owner,)).fetchone()
                if previous and time.time() - previous["seen"] >= ENGINE_ONLINE_SECONDS:
                    # An engine that went away (an on-demand one that exited idle, or a crash) cannot answer a
                    # release request. Forget its stack; GPU processes it may have left are still fenced by _gpu_wait.
                    self._fair_save(db, pid, scheduler.released(state, owner))
                    self.event(db, "scheduler", "warm-owner-offline", row["id"], {"engine": owner})
                elif previous:
                    reason = self._request_release(db, previous, row["id"], winner["by"], time.time(), winner["stack"])
                    self._wait(db, row, reason)
                    return False
        return True

    def _fair_started(self, db, jid, engine, stack, pools):
        row = db.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone()
        resource = row["resources"] if row["task"] else json.loads(row["spec"])["profile"]
        cls = f"{engine}:{stack}" if engine else f"worker:{stack}"
        persistent = False
        if engine:
            registered = db.execute("SELECT registration FROM engines WHERE id=?", (engine,)).fetchone()[0]
            persistent = json.loads(registered).get("keeps_stack", False)
        for pid, needs in job_needs(pools, row["pool"], resource).items():
            if not needs.get("gpu"):
                continue
            state = self._fair_state(db, pid)
            scheduler.started(state, cls, engine if persistent else None)
            state["ready"].pop(jid, None)
            self._fair_save(db, pid, state)
            db.execute("UPDATE jobs SET fair_class=? WHERE id=?", (cls, jid))

    def _fair_charge(self, db, row, now):
        if not row["fair_class"] or row["fair_charged"] or row["started"] is None:
            return
        pools = self._pools(db)
        resource = row["resources"] if row["task"] else json.loads(row["spec"])["profile"]
        for pid, need in job_needs(pools, row["pool"], resource).items():
            if not need.get("gpu"):
                continue
            state = self._fair_state(db, pid)
            scheduler.charge(state, row["fair_class"], max(0, now - row["started"]) * need["gpu"],
                             now, self.settings["fair_half_life_seconds"])
            self._fair_save(db, pid, state)
        db.execute("UPDATE jobs SET fair_charged=1 WHERE id=?", (row["id"],))

    def claim(self, machine):
        with self.tx() as db:
            if db.execute("SELECT value FROM settings WHERE key='paused'").fetchone()[0] == "true":
                return None
            m = db.execute("SELECT * FROM machines WHERE id=?", (machine,)).fetchone()
            if not m or m["paused"] or time.time() - m["seen"] > WORKER_ONLINE_SECONDS:
                return None
            pools, report = self._pools(db), json.loads(m["report"])
            used = self._used(db, pools)
            winners = self._fair_plan(db, pools, used)
            for r in db.execute(f"SELECT * FROM jobs WHERE machine=? AND task IS NULL AND state='queued' AND {DUE} ORDER BY priority DESC,created",
                                (machine, time.time())).fetchall():
                spec = json.loads(r["spec"])
                needs = job_needs(pools, r["pool"], spec["profile"])
                if not needs or any(pools[pid]["paused"] for pid in needs):
                    continue
                if not self._deps_met(db, spec):
                    continue
                if not fits(pools, used, needs):
                    self._wait(db, r, self._slots_reason(pools, used, needs))
                    continue
                if needs_gpu(needs):
                    if not self._fair_gate(db, r, None, pools, winners):
                        continue
                    why = self._gpu_wait(db, machine, report, (), r, f"worker:{machine}")
                    if why:
                        self._wait(db, r, why)
                        continue
                lease = secrets.token_urlsafe(32)
                db.execute("UPDATE jobs SET state='running',lease=?,updated=?,started=?,waiting=NULL WHERE id=?", (lease, time.time(), time.time(), r["id"]))
                self._fair_started(db, r["id"], None, spec["profile"], pools)
                self._settle_releases(db)
                self.event(db, f"worker:{machine}", "start", r["id"])
                job = self.job(db.execute("SELECT * FROM jobs WHERE id=?", (r["id"],)).fetchone())
                job["lease"] = lease
                job["restarts"] = self._restarts(db, r["id"])
                return job
            return None

    def _restarts(self, db, jid):
        return db.execute("SELECT COUNT(*) FROM events WHERE job=? AND action='interrupted'", (jid,)).fetchone()[0]

    def finish(self, machine, jid, lease, state, result, log):
        if state not in (*TERMINAL, "uncertain", "interrupted"):
            raise ValueError("invalid completion state")
        with self.tx() as db:
            r = db.execute("SELECT * FROM jobs WHERE id=? AND machine=? AND lease=? AND task IS NULL", (jid, machine, lease)).fetchone()
            if not r:
                raise Conflict("invalid lease")
            if r["state"] in TERMINAL:
                return
            if state == "interrupted":
                # The worker verified the process is gone (it stopped it, or the machine booted since it started).
                if json.loads(r["spec"]).get("restart") != "resume":
                    raise ValueError("only restart=resume jobs can be interrupted")
                now, restarts = time.time(), self._restarts(db, jid)
                self._fair_charge(db, r, now)
                if restarts >= MAX_RESTARTS:
                    result = {**result, "reason": f"interrupted {restarts + 1} times; not restarted again"}
                    db.execute("UPDATE jobs SET state='failed',lease=NULL,result=?,log=?,updated=?,finished=? WHERE id=?",
                               (json.dumps(result), log[-65536:], now, now, jid))
                    self.event(db, f"worker:{machine}", "failed", jid, result.get("reason"))
                else:
                    db.execute("UPDATE jobs SET state='queued',lease=NULL,started=NULL,waiting=NULL,fair_class=NULL,fair_charged=0,"
                               "result=?,log=?,updated=? WHERE id=?",
                               (json.dumps({"interrupted": result.get("reason", "machine shutdown"), "restarts": restarts + 1}),
                                log[-65536:], now, jid))
                    self.event(db, f"worker:{machine}", "interrupted", jid, result.get("reason"))
                self.bump()
                return
            if state in TERMINAL:
                self._fair_charge(db, r, time.time())
            db.execute("UPDATE jobs SET state=?,result=?,log=?,updated=?,finished=? WHERE id=?",
                       (state, json.dumps(result), log[-65536:], time.time(), time.time() if state in TERMINAL else None, jid))
            self.event(db, f"worker:{machine}", state, jid, {k: v for k, v in result.items() if k in {"exit_code", "reason", "error", "prompt_id"}})
        self.bump()

    def append_log(self, machine, jid, lease, log):
        with self.tx() as db:
            if not db.execute("UPDATE jobs SET log=? WHERE id=? AND machine=? AND lease=? AND task IS NULL", (log[-65536:], jid, machine, lease)).rowcount:
                raise Conflict("invalid lease")

    # -- v2 engines ------------------------------------------------------

    def claim_task(self, engine):
        """Admit the oldest queued task job this engine can run, or None. Also records engine liveness."""
        with self.tx() as db:
            now = time.time()
            e = db.execute("SELECT * FROM engines WHERE id=?", (engine,)).fetchone()
            if not e:
                raise KeyError("engine not enrolled")
            db.execute("UPDATE engines SET seen=? WHERE id=?", (now, engine))
            if not e["registration"] or db.execute("SELECT value FROM settings WHERE key='paused'").fetchone()[0] == "true":
                return None
            reg = json.loads(e["registration"])
            served = {t["task"]: t for t in reg["tasks"]}
            active = db.execute("SELECT COUNT(*) FROM jobs WHERE engine=? AND state IN ('running','cancelling','lost','uncertain')", (engine,)).fetchone()[0]
            if active >= reg["concurrency"]:
                return None
            pools = self._pools(db)
            pool = pools.get(e["pool"]) if e["pool"] else None
            if pool and pool["paused"]:
                return None
            report = None
            local_ok = False
            if pool and pool["machine"]:
                m = db.execute("SELECT * FROM machines WHERE id=?", (pool["machine"],)).fetchone()
                if m["paused"]:
                    return None
                report = json.loads(m["report"])
                local_ok = now - m["seen"] <= WORKER_ONLINE_SECONDS  # local slots need the machine's worker probe
            used = self._used(db, pools)
            winners = self._fair_plan(db, pools, used)
            self._settle_releases(db)
            placeholders = ",".join("?" * len(served))
            rows = db.execute(f"SELECT * FROM jobs WHERE state='queued' AND task IN ({placeholders}) AND {DUE} ORDER BY priority DESC,created",
                              [*served, now]).fetchall()
            batching = reg.get('remote_batching')
            if batching:
                from . import remote_batch
                eligible = []
                for row in rows:
                    candidate = json.loads(row['spec'])
                    registration = served[row['task']]
                    offer = offers.normalize(row['task'], registration, reg.get('capabilities') or {})
                    if (candidate.get('pool') == e['pool']
                            and candidate.get('engine') in (None, engine)
                            and self._deps_met(db, candidate)
                            and not offers.lacking(reg.get('capabilities') or {}, offer['facts'], candidate.get('requires'))
                            and not offers.reasons(row['task'], offer, candidate)
                            and fits(pools, used, job_needs(pools, e['pool'], 'remote', candidate.get('cost_cap_cents')))):
                        eligible.append(row)
                ordered = remote_batch.order(db, eligible, engine, batching, now)
                ids = {r['id'] for r in ordered}
                rows = ordered + [r for r in rows if r['id'] not in ids]
            for r in rows:
                spec = json.loads(r["spec"])
                if spec.get("pool") and spec["pool"] != e["pool"]:
                    continue
                if pool and "budget" in pool["limits"] and spec.get("pool") != e["pool"]:
                    continue  # a paid pool runs only jobs that name it (and so carry a cost cap)
                if spec.get("engine") and spec["engine"] != engine:
                    continue
                registration = served[r["task"]]
                offer = offers.normalize(r["task"], registration, reg.get("capabilities") or {})
                if offers.lacking(reg.get("capabilities") or {}, offer["facts"], spec.get("requires")):
                    continue
                why = offers.reasons(r["task"], offer, spec)
                if why:
                    entry = next(t for t in self._registry(db) if t["task"] == r["task"])
                    if any(not offers.reasons(r["task"], o["offer"], spec) for o in entry["engines"]
                           if not spec.get("pool") or o["pool"] == spec["pool"]):
                        continue  # another engine's offer takes it
                    # Submitted before any engine that could take it registered; no offer fits now.
                    db.execute("UPDATE jobs SET state='failed',result=?,updated=?,finished=? WHERE id=?",
                               (json.dumps({"error": "no engine's offer takes this call (schema): " + "; ".join(why)}), now, now, r["id"]))
                    self.event(db, f"engine:{engine}", "rejected", r["id"], why)
                    continue
                if not self._deps_met(db, spec):
                    continue
                resources = registration["resources"]
                needs = job_needs(pools, e["pool"], resources, spec.get("cost_cap_cents"))
                if resources != "remote" and not local_ok:
                    self._wait(db, r, f"waiting for {pool['machine']}'s worker probe")
                    continue
                if not fits(pools, used, needs):
                    self._wait(db, r, self._slots_reason(pools, used, needs))
                    continue
                if resources != "remote" and needs_gpu(needs):
                    if not self._fair_gate(db, r, engine, pools, winners):
                        continue
                    why = self._gpu_wait(db, pool["machine"], report, set(reg.get("pids", [])), r, f"engine:{engine}")
                    if why:
                        self._wait(db, r, why)
                        continue
                lease = secrets.token_urlsafe(32)
                db.execute("UPDATE jobs SET state='running',lease=?,updated=?,started=?,engine=?,machine=?,pool=?,resources=?,waiting=NULL WHERE id=?",
                           (lease, now, now, engine, (pool and pool["machine"]) or "", e["pool"], resources, r["id"]))
                if batching:
                    remote_batch.started(db, engine, batching, spec, now)
                stack = registration.get("stack") or r["task"].split(".")[0]
                self._fair_started(db, r["id"], engine, stack, pools)
                self._settle_releases(db)
                self.event(db, f"engine:{engine}", "start", r["id"])
                job = self.job(db.execute("SELECT * FROM jobs WHERE id=?", (r["id"],)).fetchone())
                job["lease"] = lease
                job["stack"] = stack
                job["inputs"] = {row["name"]: row["ref"] for row in
                                 db.execute("SELECT name,ref FROM job_blobs WHERE job=? AND role='input'", (r["id"],))}
                return job
            return None

    def engine_heartbeat(self, engine, pids=None, released=None):
        """Liveness and refreshed GPU process IDs. Returns {jobs: {id: state} of this engine's active jobs
        (cancel requests), release: {for, by, at, token, next_stack} or None}. The idle engine
        answers with released {token, ok, detail}; only the exact request token can settle it."""
        with self.tx() as db:
            e = db.execute("SELECT * FROM engines WHERE id=?", (engine,)).fetchone()
            if not e:
                raise KeyError("engine not enrolled")
            now = time.time()
            pools_now = self._pools(db)
            self._fair_plan(db, pools_now, self._used(db, pools_now))
            db.execute("UPDATE engines SET seen=? WHERE id=?", (now, engine))
            if pids is not None and e["registration"]:
                reg = json.loads(e["registration"])
                reg["pids"] = [int(p) for p in pids][:64]
                db.execute("UPDATE engines SET registration=? WHERE id=?", (json.dumps(reg), engine))
            self._settle_releases(db)
            stored = db.execute("SELECT release FROM engines WHERE id=?", (engine,)).fetchone()["release"]
            release = json.loads(stored) if stored else None
            if release and released and released.get("token") == release["token"] and not release.get("done"):
                release.update(done=now, ok=bool(released.get("ok")), detail=str(released.get("detail") or "")[:300])
                db.execute("UPDATE engines SET release=? WHERE id=?", (json.dumps(release), engine))
                if release["ok"]:
                    st = self._fair_state(db, e["pool"])
                    self._fair_save(db, e["pool"], scheduler.released(st, engine))
                self.event(db, f"engine:{engine}", "released" if release["ok"] else "release-failed", release["for"],
                           release["detail"] or None)
            jobs = {r["id"]: r["state"] for r in db.execute(
                "SELECT id,state FROM jobs WHERE engine=? AND state IN ('running','cancelling','lost','uncertain')", (engine,))}
            # Only an idle engine is asked; one that just claimed work keeps its GPU.
            ask = release and not release.get("done") and not jobs
            return {"jobs": jobs, "release": {k: release[k] for k in ("for", "by", "at", "token", "next_stack")} if ask else None}

    def task_progress(self, engine, jid, lease, progress, log=None):
        with self.tx() as db:
            sets, args = ["progress=?", "updated=?"], [json.dumps({"mq": "progress", **progress}), time.time()]
            if log is not None:
                sets.append("log=?")
                args.append(str(log)[-65536:])
            if not db.execute(f"UPDATE jobs SET {','.join(sets)} WHERE id=? AND engine=? AND lease=?", (*args, jid, engine, lease)).rowcount:
                raise Conflict("invalid lease")

    def _expiry(self, spec, now):
        cap = self.settings["retention_max_seconds"]
        retention = spec.get("retention") or {}
        wanted = retention.get("max_seconds" if retention.get("mode") == "until_ack" else "seconds")
        return now + min(cap, wanted if wanted is not None else cap)

    def finish_task(self, engine, jid, lease, state, result, log=""):
        if state not in (*TERMINAL, "uncertain"):
            raise ValueError("invalid completion state")
        result = TaskResult(**(result or {})).model_dump(exclude_none=True)
        with self.tx() as db:
            r = db.execute("SELECT * FROM jobs WHERE id=? AND engine=? AND lease=?", (jid, engine, lease)).fetchone()
            if not r:
                raise Conflict("invalid lease")
            if r["state"] in TERMINAL:
                return
            for artifact in result.get("artifacts", []):
                if not db.execute("SELECT 1 FROM blobs WHERE ref=?", (artifact["blob"],)).fetchone():
                    raise ValueError(f"artifact blob has not been uploaded: {artifact['blob']}")
            now = time.time()
            if state in TERMINAL:
                self._fair_charge(db, r, now)
            finished = now if state in TERMINAL else None
            expires = self._expiry(json.loads(r["spec"]), now)
            db.execute("UPDATE jobs SET state=?,result=?,log=?,updated=?,finished=?,expires=? WHERE id=?",
                       (state, json.dumps(result), (log or r["log"])[-65536:], now, finished, expires, jid))
            for i, artifact in enumerate(result.get("artifacts", [])):
                db.execute("INSERT OR REPLACE INTO job_blobs VALUES(?,?,?,?)", (jid, "output", str(i), artifact["blob"]))
            self.event(db, f"engine:{engine}", state, jid, {k: v for k, v in result.items() if k == "error"} or None)
        self.bump()

    # -- blobs and retention ---------------------------------------------

    def add_blob(self, ref, size, uploader):
        with self.tx() as db:
            # Re-uploading refreshes the grace period that protects unreferenced uploads from pruning.
            db.execute("INSERT INTO blobs VALUES(?,?,?,?) ON CONFLICT(ref) DO UPDATE SET created=excluded.created",
                       (ref, size, time.time(), uploader))

    def blob_known(self, ref):
        with self.tx() as db:
            return db.execute("SELECT 1 FROM blobs WHERE ref=?", (ref,)).fetchone() is not None

    def ack(self, jid, actor):
        with self.tx() as db:
            r = db.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone()
            if not r:
                raise KeyError("job not found")
            if r["task"] is None:
                raise Conflict("only task jobs have retained outputs")
            if r["state"] not in TERMINAL:
                raise Conflict(f"cannot acknowledge a {r['state']} job")
            if r["acked"] is None:
                db.execute("UPDATE jobs SET acked=? WHERE id=?", (time.time(), jid))
                self.event(db, actor, "ack", jid)
        return self.get(jid)

    def prune(self, now=None, free_bytes=None):
        """Delete outputs past retention or acknowledged, then the oldest outputs while over budget."""
        now = now or time.time()
        s = self.settings
        doomed, pruned_jobs = set(), {}
        with self.tx() as db:
            refs = {r["ref"]: r for r in db.execute("SELECT * FROM blobs")}
            protected = {r[0] for r in db.execute(
                "SELECT b.ref FROM job_blobs b JOIN jobs j ON j.id=b.job WHERE b.role='input' AND j.state NOT IN ('succeeded','failed','cancelled')")}
            live_outputs = {}
            for r in db.execute("SELECT b.ref, j.id, j.finished FROM job_blobs b JOIN jobs j ON j.id=b.job "
                                "WHERE b.role='output' AND j.pruned=0 AND j.acked IS NULL AND (j.expires IS NULL OR j.expires>?)", (now,)):
                live_outputs.setdefault(r["ref"], []).append((r["finished"] or now, r["id"]))
            # A fresh upload waits out the grace period even if a finished job used it as input: a client re-uploads
            # it for its next job. Outputs follow their job's retention instead.
            # Results are stored by content, so a new job's identical output re-uploads this ref before its finish
            # names it: an upload newer than every job that output the ref waits out the grace period too.
            outputs = {r[0]: r[1] or 0 for r in db.execute(
                "SELECT b.ref, MAX(j.finished) FROM job_blobs b JOIN jobs j ON j.id=b.job WHERE b.role='output' GROUP BY b.ref")}
            for ref, row in refs.items():
                if ref in protected or ref in live_outputs:
                    continue
                if (ref not in outputs or row["created"] > outputs[ref]) and now - row["created"] < s["upload_grace_seconds"]:
                    continue
                doomed.add(ref)
            total = sum(r["bytes"] for ref, r in refs.items() if ref not in doomed)
            free = self.blobs.free_bytes() if free_bytes is None else free_bytes
            budget = min(s["budget_max_bytes"], int((free + total) * s["budget_free_percent"] / 100))
            if total > budget:
                candidates = sorted((min(owners)[0], ref) for ref, owners in live_outputs.items() if ref not in protected)
                for _, ref in candidates:
                    if total <= budget:
                        break
                    doomed.add(ref)
                    total -= refs[ref]["bytes"]
                    for _, jid in live_outputs[ref]:
                        pruned_jobs[jid] = "storage budget"
            for ref in doomed:
                for r in db.execute("SELECT j.id, j.acked, j.expires FROM job_blobs b JOIN jobs j ON j.id=b.job "
                                    "WHERE b.ref=? AND b.role='output' AND j.pruned=0", (ref,)):
                    pruned_jobs.setdefault(r["id"], "acknowledged" if r["acked"] else "retention expired")
                db.execute("DELETE FROM blobs WHERE ref=?", (ref,))
            for jid, reason in pruned_jobs.items():
                db.execute("UPDATE jobs SET pruned=1 WHERE id=?", (jid,))
                self.event(db, "retention", "prune", jid, reason)
        for ref in doomed:
            self.blobs.delete(ref)
        return {"deleted": len(doomed), "jobs": len(pruned_jobs)}

    # -- recovery --------------------------------------------------------

    def reconcile(self, jid, actor, note):
        if len(note.strip()) < 10:
            raise ValueError("describe how you verified the external work has stopped")
        with self.tx() as db:
            r = db.execute("SELECT state FROM jobs WHERE id=?", (jid,)).fetchone()
            if not r or r[0] not in ("lost", "uncertain", "cancelling"):
                raise Conflict("only lost/uncertain/cancelling jobs can be reconciled")
            now = time.time()
            reconciled = db.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone()
            self._fair_charge(db, reconciled, now)
            # An administrator verified this execution stopped. Forget its stack affinity;
            # any surviving GPU process is still independently fenced by the fresh probe.
            for pool in db.execute("SELECT id FROM fair_pools").fetchall():
                st = self._fair_state(db, pool["id"])
                self._fair_save(db, pool["id"], scheduler.released(st, reconciled["engine"]))
            db.execute("UPDATE jobs SET state='failed',lease=NULL,result=?,updated=?,finished=? WHERE id=?",
                       (json.dumps({"reconciled": note}), now, now, jid))
            self.event(db, actor, "reconcile", jid, note)
        self.bump()

    def mark_lost(self):
        with self.tx() as db:
            now = time.time()
            rows = db.execute("SELECT j.id FROM jobs j JOIN machines m ON m.id=j.machine WHERE j.state='running' AND j.task IS NULL AND m.seen<?", (now - 30,)).fetchall()
            rows += db.execute("SELECT j.id FROM jobs j JOIN engines e ON e.id=j.engine WHERE j.state='running' AND j.task IS NOT NULL AND e.seen<?", (now - ENGINE_LOST_SECONDS,)).fetchall()
            for r in rows:
                db.execute("UPDATE jobs SET state='lost',updated=? WHERE id=?", (now, r[0]))
                self.event(db, "scheduler", "lost", r[0], "Resource reservation retained; no automatic retry")

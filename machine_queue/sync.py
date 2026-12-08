"""Code sync: WORKER-GPU and the Mac run the same commit of every shared repository.

Every `interval_seconds` this service fetches each repository's `main` from GitHub. A repository where this
machine is working on something new (uncommitted changes to tracked files, commits not on GitHub, or
another branch checked out) is left alone and reported. Otherwise it is set to exactly what GitHub has
(`git reset --hard origin/main`: the tree is clean and nothing local is unpushed, so nothing is lost),
and the services that run the changed files are rebuilt and restarted. The same happens on the machine
that pushed: once its work is committed and pushed, its services restart onto it too ("deployed" below
is the commit each repository's services last restarted for).

Restarts go through each project's `services.sh` (start, stop, restart, status), only for services that run
on this machine (`services.sh status`), and never cut work off. An engine is asked to finish its running jobs
and exit (the supervisor starts it again on the new code). Machine Queue itself, the ComfyUI manager and the
apps restart only when nothing they run is busy; for Machine Queue, after `drain_after_seconds` of waiting
for a quiet moment, new starts are paused so running work can finish, then resumed after the restart.

Configuration: data/sync.json (examples/sync.json). State and pending restarts: data/sync-state.json;
log: data/sync.log (and stderr).

Restart on request: an operator or agent asks this machine's Machine Queue (`POST /api/services/restart`,
MCP `restart_service`) to restart one of the actions below (`svc:<project>`, `engine:<name>`, `comfy-manager`,
...). The queue files the request in data/sync-requests/ and this service runs it like a restart after a push:
in this machine's own service session, without cutting work off. Never restart a service over SSH: a process
started from an SSH session on Windows cannot follow directory junctions (error 448), so its engines fail.

    python -m machine_queue.sync serve      # the service (reverse-proxy task mq-sync / launchd internal.mq-sync)
    python -m machine_queue.sync once       # one pass now (e.g. right after pushing, from the other machine)
    python -m machine_queue.sync status
"""
import argparse
import fnmatch
import json
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

from .config import DATA

CONFIG = DATA / "sync.json"
STATE = DATA / "sync-state.json"
LOG = DATA / "sync.log"
NOW = DATA / "sync-now"  # touched by `sync once` while the service runs: it passes at once
REQUESTS = DATA / "sync-requests"  # one JSON file per requested action, written by the queue's /api/services/restart
BUSY = ("running", "cancelling")


def actions(cfg):
    """The action names a restart request may name: the configured ones and engine:<name> for every engine here."""
    names = set(cfg.get("actions", {}))
    try:
        names |= {"engine:" + e["name"] for e in json.loads((DATA / "config.json").read_text(encoding="utf-8")).get("engines", [])}
    except (OSError, ValueError, KeyError):
        pass
    return sorted(names)


def request(action, by, cfg=None):
    """File a restart request for the sync service and wake it. Raises ValueError for an unknown action."""
    if cfg is None:
        cfg = json.loads(CONFIG.read_text(encoding="utf-8"))
    known = actions(cfg)
    if action not in known:
        raise ValueError(f"unknown service {action!r}; this machine has: {', '.join(known)}")
    import uuid
    REQUESTS.mkdir(parents=True, exist_ok=True)
    path = REQUESTS / f"{time.time():.0f}-{uuid.uuid4().hex[:8]}.json"
    tmp = path.with_suffix(".partial")
    tmp.write_text(json.dumps({"action": action, "by": by, "at": time.time()}), encoding="utf-8")
    os.replace(tmp, path)
    NOW.touch()
    return {"service": action, "requested_by": by, "pending": True}


def log(*parts):
    line = time.strftime("%Y-%m-%d %H:%M:%S") + " [sync] " + " ".join(str(p) for p in parts)
    print(line, file=sys.stderr, flush=True)
    try:
        with LOG.open("a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass


def git(path, *args, env=None, check=True):
    out = subprocess.run(["git", "-C", str(path), *args], capture_output=True, text=True, env=env,
                         creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0)
    if check and out.returncode:
        raise RuntimeError(f"git {' '.join(args)}: {out.stderr.strip()[:500]}")
    return out.stdout.strip()


def default_bash():
    """Git Bash on Windows (the bash beside git; a bare "bash" there may be WSL's), else bash."""
    if os.name == "nt":
        import shutil
        found = shutil.which("git")
        if found:
            for folder in Path(found).parents:  # git.exe sits in cmd/, bin/ or ucrt64/bin/ of Git for Windows
                for candidate in (folder / "bin" / "bash.exe", folder / "usr" / "bin" / "bash.exe"):
                    if candidate.is_file():
                        return str(candidate)
    return "bash"


def changed_actions(rules, files):
    """The actions the rules name for the changed files, in rule order, each once. A rule matches a file one of
    its "paths" patterns matches and none of its "except" patterns does."""
    out = []
    for rule in rules:
        hit = lambda f: (any(fnmatch.fnmatch(f, p) for p in rule["paths"])
                         and not any(fnmatch.fnmatch(f, p) for p in rule.get("except", [])))
        if any(hit(f) for f in files):
            out += [a for a in rule["do"] if a not in out]
    return out


def working_on_something_new(path, branch="main", upstream=True):
    """Why this checkout must be left alone, or None. Without an upstream (this machine is the repository's
    source) only uncommitted changes and another branch count."""
    current = git(path, "rev-parse", "--abbrev-ref", "HEAD")
    if current != branch:
        return f"on branch {current}, not {branch}"
    dirty = git(path, "status", "--porcelain", "--untracked-files=no")
    if dirty:
        return f"uncommitted changes ({len(dirty.splitlines())} files)"
    if upstream:
        ahead = git(path, "rev-list", "--count", f"origin/{branch}..HEAD")
        if ahead != "0":
            return f"{ahead} commit(s) not pushed to its source"
    return None


class Sync:
    def __init__(self, cfg, state_path=STATE):
        self.cfg = cfg
        self.state_path = Path(state_path)
        try:
            self.state = json.loads(self.state_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            self.state = {}
        self.state.setdefault("repos", {})
        self.state.setdefault("pending", [])
        self.env = dict(os.environ)
        # git_ssh_key is for GitHub only; other SSH remotes (the Mac) use the machine's own SSH setup.
        self.github_env = dict(self.env)
        if cfg.get("git_ssh_key"):
            key = Path(os.path.expanduser(cfg["git_ssh_key"])).as_posix()  # git runs this through sh: no backslashes
            self.github_env["GIT_SSH_COMMAND"] = f"ssh -o IdentitiesOnly=yes -o BatchMode=yes -i {key}"

    def git_env(self, url):
        return self.github_env if "github.com" in url else self.env

    def save(self):
        tmp = self.state_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.state, indent=2), encoding="utf-8")
        tmp.replace(self.state_path)

    # -- one repository ------------------------------------------------------------------------------------

    def check_repo(self, repo):
        """repo: {name, path, url | source: "local", push_to?, rules}. url is where this machine takes the code
        from (GitHub, or the Mac over SSH for code that lives only there); source "local" means this machine
        is where the code lives (no fetch); push_to then names a copy on the other machine to update."""
        path, name = Path(repo["path"]), repo["name"]
        st = self.state["repos"].setdefault(name, {})
        local = repo.get("source") == "local"
        if not local:
            git(path, "-c", "fetch.prune=false", "fetch", "-q", repo["url"], "+refs/heads/main:refs/remotes/origin/main",
                env=self.git_env(repo["url"]))
        head = git(path, "rev-parse", "HEAD")
        remote = head if local else git(path, "rev-parse", "origin/main")
        st.setdefault("deployed", head)  # first run: what runs now is what is checked out
        why = working_on_something_new(path, upstream=not local)
        if why:
            if st.get("state") != "working" or st.get("detail") != why:
                log(f"{name}: left alone, working on something new here: {why} (its source has {remote[:7]})")
            st.update(state="working", detail=why, head=head, remote=remote, at=time.time())
            return
        if head != remote:
            git(path, "reset", "-q", "--hard", "origin/main")
            log(f"{name}: {head[:7]} -> {remote[:7]} from {repo['url']}")
            head = remote
        if repo.get("push_to") and st.get("pushed") != head:
            # The other machine's copy takes it only if it is clean there (receive.denyCurrentBranch=updateInstead).
            out = subprocess.run(["git", "-C", str(path), "push", "-q", repo["push_to"], "HEAD:main"], capture_output=True,
                                 text=True, env=self.git_env(repo["push_to"]), creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0)
            if out.returncode:
                log(f"{name}: not pushed to {repo['push_to']}: {out.stderr.strip()[-300:]}")
            else:
                st["pushed"] = head
                log(f"{name}: pushed {head[:7]} to {repo['push_to']}")
        if st["deployed"] != head:
            files = git(path, "diff", "--name-only", st["deployed"], head, check=False).splitlines() or ["*"]
            actions = changed_actions(repo.get("rules", []), files)
            log(f"{name}: {len(files)} file(s) changed since {st['deployed'][:7]}; actions: {', '.join(actions) or 'none'}")
            for action in actions:
                if action not in self.state["pending"]:
                    self.state["pending"].append(action)
            st["deployed"] = head
        st.update(state="synced", detail=None, head=head, remote=remote, at=time.time())

    # -- actions ----------------------------------------------------------------------------------------------

    def queue_jobs(self):
        """This machine's queue jobs that are running (empty when the queue does not answer)."""
        try:
            token = (DATA / "agent.token").read_text(encoding="utf-8").strip()
            req = urllib.request.Request("http://127.0.0.1:8787/api/state", headers={"Authorization": "Bearer " + token})
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
            with opener.open(req, timeout=15) as r:
                state = json.loads(r.read())
        except (OSError, ValueError):
            return None
        return [j for j in state["jobs"] if j["state"] in BUSY or j["state"] == "queued"]

    def quiet(self, include_queued=False):
        jobs = self.queue_jobs()
        if jobs is None:
            return True  # nothing answers: nothing of the queue's can be cut off
        # A queued job whose not_before is still to come cannot start, so it does not hold a restart back.
        due = lambda j: not (j.get("not_before") and j["not_before"] > time.time())
        return not [j for j in jobs if j["state"] in BUSY or (include_queued and j["state"] == "queued" and due(j))]

    def run_command(self, spec):
        if spec.get("if_listening") and not self.listening(spec["if_listening"]):
            return True  # not running here: nothing to restart
        out = subprocess.run(spec["argv"], cwd=spec.get("cwd"), capture_output=True, text=True,
                             timeout=spec.get("timeout", 1800), env={**self.env, **spec.get("env", {})},
                             shell=False, creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0)
        if out.returncode:
            raise RuntimeError(f"{spec['argv'][0]} exited {out.returncode}: {(out.stderr or out.stdout).strip()[-800:]}")
        return True

    def drained(self):
        """True once nothing runs. After drain_after_seconds of waiting for that, new starts are paused so
        running work can finish (resumed after the restart: see resume_if_paused)."""
        if self.quiet():
            return True
        waited = time.time() - self.state.setdefault("waiting_since", time.time())
        if waited > self.cfg.get("drain_after_seconds", 600) and not self.state.get("paused_by_sync"):
            from .store import Store
            store = Store(DATA / "queue.sqlite3")
            if not store.snapshot()["paused"]:
                store.pause(True, "code-sync")
                self.state["paused_by_sync"] = True
                log("queue: paused new starts so running work can finish before a restart")
        return False

    def resume_if_paused(self):
        self.state.pop("waiting_since", None)
        if self.state.pop("paused_by_sync", None):
            from .store import Store
            Store(DATA / "queue.sqlite3").pause(False, "code-sync")
            log("queue: new starts resumed")

    def steps(self, spec):
        """Several commands in order (e.g. services.sh stop, uv sync, services.sh start), once nothing runs."""
        if spec.get("drain") and not self.drained():
            return False
        bash = self.cfg.get("bash") or default_bash()
        for argv in spec["steps"]:
            argv = [bash if a == "{bash}" else a for a in argv]
            self.run_command({"argv": argv, "cwd": spec.get("cwd"), "timeout": spec.get("timeout", 1800)})
        if spec.get("drain"):
            self.resume_if_paused()
        return True

    def service_restart(self, spec):
        """`services.sh restart` in a project, if `services.sh status` says it runs here; once the queue is quiet
        (default) or right away (when_quiet false: it refuses itself while it has work, like Machine Queue's)."""
        if spec.get("drain"):
            if not self.drained():
                return False
        elif spec.get("when_quiet", True) and not self.quiet(include_queued=spec.get("include_queued", True)):
            return False
        script = str(Path(spec["path"]) / "services.sh")
        bash = self.cfg.get("bash") or default_bash()
        kw = dict(cwd=spec["path"], capture_output=True, text=True, stdin=subprocess.DEVNULL, env=self.env,
                  creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0)
        if subprocess.run([bash, script, "status"], timeout=120, **kw).returncode:
            log(f"{spec['path']}: not running here, nothing to restart")
            return True
        out = subprocess.run([bash, script, "restart"], timeout=spec.get("timeout", 900), **kw)
        if out.returncode:
            if spec.get("retry_on_failure"):
                log(f"{spec['path']}: restart refused for now: {(out.stderr or out.stdout).strip()[-300:]}")
                return False
            raise RuntimeError(f"services.sh restart exited {out.returncode}: {(out.stderr or out.stdout).strip()[-600:]}")
        if spec.get("drain"):
            self.resume_if_paused()
        return True

    @staticmethod
    def listening(port):
        import socket
        try:
            with socket.create_connection(("127.0.0.1", int(port)), timeout=1):
                return True
        except OSError:
            return False

    def engine_restart(self, name):
        """Ask an engine to finish its jobs and exit; its supervisor starts it again."""
        cfg = json.loads((DATA / "config.json").read_text(encoding="utf-8"))
        for engine in cfg.get("engines", []):
            if engine["name"] != name:
                continue
            argv = engine.get("argv", [])
            path = engine.get("env", {}).get("MQ_ENGINE_CONFIG") or (argv[argv.index("--config") + 1] if "--config" in argv else None)
            if not path:
                raise RuntimeError(f"engine {name}: no MQ_ENGINE_CONFIG and no --config in its argv")
            cred = json.loads(Path(path).read_text(encoding="utf-8"))
            state_dir = Path(cred.get("state_dir") or Path.home() / ".mq-engine" / cred["engine"])
            if "--state-dir" in argv:   # an engine given --state-dir keeps its SDK state there or in its "engine" folder (modal_engine)
                sd = Path(argv[argv.index("--state-dir") + 1])
                state_dir = next((d for d in (sd / "engine", sd) if (d / "journal").is_dir()), state_dir)
            state_dir.mkdir(parents=True, exist_ok=True)
            (state_dir / "restart-requested").touch()
            return True
        return True  # no such engine on this machine

    def comfy_quiet(self):
        try:
            from mq_engine_comfy.manager import ManagerClient
        except ImportError:
            sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "sdk"))
            from mq_engine_comfy.manager import ManagerClient
        try:
            installs = ManagerClient("http://127.0.0.1:8791", token_file=DATA / "comfy-manager.token").status()["installs"]
        except Exception:
            return True
        return all(not i["leases"] and i["state"] in ("stopped", "failed", "blocked") for i in installs.values())

    def do(self, name):
        """Run one action; False means not yet (it stays pending)."""
        spec = self.cfg["actions"].get(name)
        if spec is None:
            if name.startswith("engine:"):
                return self.engine_restart(name.split(":", 1)[1])
            raise RuntimeError(f"unknown action {name}")
        kind = spec.get("kind", "command")
        if kind == "comfy-manager":
            if not (self.comfy_quiet() and self.quiet()):
                return False
            return self.run_command(spec)
        if kind == "self":
            return True  # handled after the pass
        if kind == "service":
            return self.service_restart(spec)
        if kind == "steps":
            return self.steps(spec)
        if spec.get("when_quiet") and not self.quiet(include_queued=True):
            return False
        return self.run_command(spec)

    def take_requests(self):
        """Move restart requests filed by the queue (data/sync-requests/) into the pending actions."""
        if not REQUESTS.is_dir():
            return
        known = actions(self.cfg)
        for path in sorted(REQUESTS.glob("*.json")):
            try:
                req = json.loads(path.read_text(encoding="utf-8"))
                action = req["action"]
                if action not in known:
                    log(f"request from {req.get('by')}: unknown action {action}, ignored")
                elif action not in self.state["pending"]:
                    self.state["pending"].append(action)
                    log(f"{action}: requested by {req.get('by')}")
            except (OSError, ValueError, KeyError) as exc:
                log(f"{path.name}: unreadable request ({exc}), ignored")
            path.unlink(missing_ok=True)
        self.save()

    def run_pending(self):
        pending = self.state["pending"]
        # Machine Queue's own restart starts every engine again: separate engine requests are then moot.
        if any(self.cfg.get("actions", {}).get(a, {}).get("restarts_engines") for a in pending):
            pending[:] = [a for a in pending if not a.startswith("engine:")]
        for action in list(pending):
            try:
                done = self.do(action)
            except Exception as exc:
                log(f"{action}: failed: {exc}")
                done = True  # a failed build or restart is reported, not retried forever
            if done:
                pending.remove(action)
                log(f"{action}: done")
            self.save()

    def once(self):
        for repo in self.cfg["repos"]:
            try:
                self.check_repo(repo)
            except Exception as exc:
                log(f"{repo['name']}: {exc}")
            self.save()
        self.take_requests()
        restart_self = "self" in self.state["pending"]
        self.run_pending()
        return restart_self

    def serve(self):
        log(f"watching {', '.join(r['name'] for r in self.cfg['repos'])} every {self.cfg.get('interval_seconds', 60)} s")
        while True:
            if self.once():
                log("sync's own code changed: exiting so its supervisor starts the new one")
                sys.exit(3)
            deadline = time.time() + self.cfg.get("interval_seconds", 60)
            while time.time() < deadline and not NOW.exists():
                time.sleep(1)
            NOW.unlink(missing_ok=True)


def main(argv=None):
    ap = argparse.ArgumentParser(prog="machine_queue.sync", description=__doc__.split("\n\n")[0])
    ap.add_argument("command", choices=["serve", "once", "status"])
    ap.add_argument("--config", type=Path, default=CONFIG)
    a = ap.parse_args(argv)
    cfg = json.loads(a.config.read_text(encoding="utf-8"))
    sync = Sync(cfg)
    if a.command == "status":
        print(json.dumps(sync.state, indent=2))
        return
    from .locking import single_instance
    if a.command == "once":
        try:
            with single_instance(DATA / "sync.lock"):
                sync.once()
                print(json.dumps(sync.state["repos"], indent=2))
        except SystemExit:
            NOW.touch()
            print("the sync service is running: asked it to check GitHub now (see data/sync.log)")
        return
    with single_instance(DATA / "sync.lock"):
        sync.serve()


if __name__ == "__main__":
    main()

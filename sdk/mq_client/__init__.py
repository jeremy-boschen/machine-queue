"""Machine Queue for apps and scripts: call a task, wait, fetch its outputs verified, acknowledge.

    import mq_client
    q = mq_client.connect()                     # this machine's gateway and queue (see connect)
    result = q.call("image_caption", {"question": "What is in the picture?"}, files={"image": "x.png"})
    print(result.text)                          # outputs are downloaded, SHA-256 checked, and acked

    job = q.submit("image_generate", {"prompt": "..."})   # or step by step
    state = q.wait(job["id"], on_progress=print)
    paths = q.fetch(state, "out/")              # {role: Path}
    q.ack(job["id"])

Calls go through Machine Queue's tools (`GET /api/tools`, `POST /api/tools/{name}`, the same list agents get
over MCP): through the gateway when there is one, so a job can run on any machine's pool, else (or while the
gateway is down) this machine's queue, which serves the same tools with its own pools only. The queue may be
unreachable for a while (a restarting coordinator); waiting, downloads and acks ride that out instead of
failing work that is still going on there.

Configuration, a JSON file (an app keeps its own, gitignored):

    {"server": "http://127.0.0.1:8787", "token_file": ".../machine-queue/data/<app>.token",
     "gateway": {"server": "http://127.0.0.1:8790", "token_file": ".../machine-queue/data/gateway.token"}}

`token` may be inline. Standard library only; the HTTP client is mq_engine's.
"""
from __future__ import annotations

import json
import mimetypes
import os
import sys
import time
from collections.abc import Callable
from pathlib import Path
from urllib.parse import quote

try:
    from mq_engine.client import Client, CoordinatorError
except ImportError:  # imported by path from a checkout (sdk/ beside this package)
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from mq_engine.client import Client, CoordinatorError

TERMINAL = ('succeeded', 'failed', 'cancelled')
STUCK = ('lost', 'uncertain')
SDK = Path(__file__).resolve().parent.parent
DATA = SDK.parent / 'data'  # this machine's machine-queue data/, for connect()'s defaults


class JobFailed(RuntimeError):
    """A call's job ended without succeeding; .job is its last state."""

    def __init__(self, job: dict):
        error = (job.get('result') or {}).get('error') or (job.get('result') or {}).get('reconciled') or job['state']
        super().__init__(f"{job.get('task') or 'job'} {job['id']} {job['state']}: {error}")
        self.job = job


# -- configuration ---------------------------------------------------------------------------------

def load_config(path: Path | str, *, required: bool = False) -> dict | None:
    path = Path(path)
    try:
        cfg = json.loads(path.read_text(encoding='utf-8'))
    except FileNotFoundError:
        if required:
            raise SystemExit(f'{path} is missing.')
        return None
    if not isinstance(cfg, dict) or not cfg.get('server') or not (cfg.get('token') or cfg.get('token_file')):
        raise SystemExit(f'{path.name} needs server and token or token_file.')
    return cfg


def client(cfg: dict) -> Client:
    """An HTTP client for a loaded config (server plus token or token_file)."""
    token = cfg.get('token') or Path(cfg['token_file']).read_text(encoding='utf-8').strip()
    return Client(cfg['server'], token)


def default_config() -> dict:
    """This machine's queue and gateway with the agent and gateway tokens in machine-queue's data/."""
    if not (DATA / 'agent.token').is_file():
        raise SystemExit(f'No Machine Queue credentials in {DATA}; pass a config file (MQ_CLIENT_CONFIG).')
    cfg = {'server': 'http://127.0.0.1:8787', 'token_file': str(DATA / 'agent.token')}
    if (DATA / 'gateway.token').is_file():
        cfg['gateway'] = {'server': 'http://127.0.0.1:8790', 'token_file': str(DATA / 'gateway.token')}
    return cfg


def connect(config: dict | Path | str | None = None) -> Queue:
    """A Queue from a config dict or file; else MQ_CLIENT_CONFIG; else this machine's defaults."""
    if config is None:
        config = os.environ.get('MQ_CLIENT_CONFIG') or None
    if isinstance(config, (str, Path)):
        config = load_config(config, required=True)
    return Queue.from_config(config or default_config())


# -- riding out an unreachable queue ---------------------------------------------------------------

def unreachable(error: BaseException) -> bool:
    """The queue cannot be reached right now, as opposed to one that answered with a refusal."""
    status = getattr(error, 'status', None)
    return isinstance(error, OSError) or status is not None and (status == 0 or status >= 500)


def refused_connection(error: BaseException) -> bool:
    """Nothing answered at all, so nothing was sent: safe to send the same request elsewhere."""
    return isinstance(getattr(error, 'reason', None), ConnectionRefusedError) or isinstance(error, ConnectionRefusedError)


def patiently(action: Callable, seconds: float = 600, pause: float = 2.0):
    """Run action, retrying while the queue is unreachable, for up to `seconds`."""
    deadline = time.monotonic() + seconds
    while True:
        try:
            return action()
        except Exception as error:
            if not unreachable(error) or time.monotonic() >= deadline:
                raise
            time.sleep(pause)


def wait(queue, job_id: str, *, poll: float = 1.0, timeout: float | None = None,
         on_state: Callable[[dict], None] | None = None,
         on_unreachable: Callable[[BaseException], None] | None = None,
         stop: Callable[[dict], bool] | None = None) -> dict:
    """Poll a job until it ends (or `stop(state)` says so) and return its last state.

    While the queue is unreachable the job goes on there, so this keeps asking
    (on_unreachable is told each time). TimeoutError after `timeout` seconds."""
    start = time.monotonic()
    while timeout is None or time.monotonic() - start < timeout:
        try:
            state = queue.call('GET', f'/api/jobs/{job_id}')
        except Exception as error:
            if not unreachable(error):
                raise
            if on_unreachable:
                on_unreachable(error)
            time.sleep(max(poll, 2.0))
            continue
        if on_state:
            on_state(state)
        if state['state'] in TERMINAL or (stop and stop(state)):
            return state
        time.sleep(poll)
    raise TimeoutError(f'Machine Queue job {job_id} did not finish in time')


def artifacts(state: dict) -> dict[str, dict]:
    """The job's artifacts by role (the last one of a role wins; see all_artifacts)."""
    return {a['role']: a for a in all_artifacts(state)}


def all_artifacts(state: dict) -> list[dict]:
    return list((state.get('result') or {}).get('artifacts', []))


def download(queue, state: dict, destinations: dict[str, Path], seconds: float = 600) -> list[str]:
    """Download each role in `destinations` the job produced (verified by the SDK); returns the roles saved."""
    saved, found = [], artifacts(state)
    for role, dest in destinations.items():
        if role in found:
            blob = found[role]['blob']
            patiently(lambda blob=blob, dest=dest: queue.download(blob, dest), seconds)
            saved.append(role)
    return saved


def ack(queue, job_id: str, seconds: float = 600) -> None:
    patiently(lambda: queue.call('POST', f'/api/jobs/{job_id}/ack'), seconds)


# -- machines and pools ------------------------------------------------------------------------------

class Pooled:
    """The gateway's client for one job, with its blobs fetched from the pool it ran in."""

    def __init__(self, client, pool: str):
        self.client, self.pool = client, pool

    def call(self, *args, **kwargs):
        return self.client.call(*args, **kwargs)

    def upload(self, source):
        return self.client.upload(source, pool=self.pool)

    def download(self, ref, dest):
        return self.client.download(ref, dest, pool=self.pool)


class Machines:
    """Where an app's work runs: its own machine's queue, and every machine's pools through the gateway.

    targets(tool, requires) lists the pools that serve a tool, this machine's first, each saying whether
    an engine there has everything `requires` names (Machine Queue matches it against the capabilities
    engines publish: devices, profiles, features, models...). call(tool, arguments, files) submits; with
    no `pool` in arguments the queue picks this machine when it can, else a machine that has what the job
    requires. Job IDs through the gateway carry their pool; for_job(id) gives the client that follows it
    (wait, download and ack take it)."""

    def __init__(self, own, gateway=None):
        self.own, self.gateway = own, gateway
        self._host = None

    @classmethod
    def from_config(cls, cfg: dict) -> 'Machines':
        gateway = cfg.get('gateway')
        return cls(client(cfg), client(gateway) if gateway else None)

    def host(self) -> str | None:
        """This machine's name in Machine Queue (the gateway's), once it has answered."""
        if self._host is None and self.gateway is not None:
            try:
                self._host = self.gateway.call('GET', '/health').get('host')
            except Exception as error:
                if not unreachable(error):
                    raise
        return self._host

    def _either(self, action: Callable):
        """action(client, through_gateway) on the gateway; on this machine's queue without one, or while
        nothing answers at the gateway. Returns (result, through_gateway, why the gateway was skipped)."""
        if self.gateway is not None:
            try:
                return action(self.gateway, True), True, None
            except Exception as error:
                if not refused_connection(error):
                    raise
                why = f'Machine Queue gateway unreachable ({error})'
        else:
            why = None
        return action(self.own, False), False, why

    def tools(self) -> list[dict]:
        return self._either(lambda c, _: c.call('GET', '/api/tools'))[0]

    def targets(self, tool: str, requires: dict | None = None, arguments: dict | None = None) -> dict:
        """{'targets': [{pool, host, label, here, online, fits, missing, reasons, output_class, estimate, paid,
        engines, offers}], 'choice': {show, classes, pick, why} or None, 'gateway': bool, 'note': why other
        machines are missing, or None}. With arguments (a tool call's), each pool is checked against what
        its engines offer for that call, and reasons say why one cannot take it. choice.show says whether
        "which tool, where" matters: the fitting places give different outputs, or differ a lot in cost."""
        if arguments is not None:
            body = {**arguments, **({'requires': requires} if requires else {})}
            ask_path = f'/api/tools/{tool}/targets?choice=1'
        else:
            body = None
            ask_path = f'/api/tools/{tool}/targets?choice=1' + ('&requires=' + quote(json.dumps(requires)) if requires else '')

        def ask(c, _):
            try:
                return c.call('POST', ask_path, body) if body is not None else c.call('GET', ask_path)
            except Exception as error:
                if getattr(error, 'status', None) == 404:  # no engine registers this tool now
                    return []
                raise
        found, through, why = self._either(ask)
        choice = None
        if isinstance(found, dict):  # a queue that knows choice; an older one sends the list alone
            found, choice = found['targets'], found.get('choice')
        here = self.host() if through else None
        for t in found:
            t['here'] = (t.get('host') == here) if through else True
            t['label'] = 'This machine' if t['here'] else f"{(t.get('host') or t['pool']).upper()} ({t['pool']})"
        return {'targets': found, 'choice': choice, 'gateway': through, 'note': why}

    def call(self, tool: str, arguments: dict, files: dict | None = None) -> dict:
        """Submit a tool call. files ({input name: bytes or path}) are uploaded to the pool it will run in
        and named in its inputs. A job for another machine's pool needs the gateway answering."""
        def submit(c, through):
            args = dict(arguments)
            if files:
                if through and not args.get('pool'):
                    # Pin the pool the inputs go to, so the job runs where they are.
                    # Routed by the whole call, so the pool's engines take this payload and these inputs.
                    routed = {**args, 'inputs': {**args.get('inputs', {}), **{name: 'sha256:' + '0' * 64 for name in files}}}
                    args['pool'] = c.call('POST', f'/api/tools/{tool}/route', routed)['pool']
                args['inputs'] = {**args.get('inputs', {}), **{name: c.upload(data, pool=args.get('pool')) if through else c.upload(data)
                                                               for name, data in files.items()}}
            return c.call('POST', f'/api/tools/{tool}', args)
        return self._either(submit)[0]

    def for_job(self, job_id: str):
        """The client that follows a job: the gateway for a pool-prefixed ID, else this machine's queue."""
        pool, sep, _ = str(job_id).partition(':')
        return Pooled(self.gateway, pool) if sep and self.gateway is not None else self.own


# -- the facade apps and scripts use ---------------------------------------------------------------------

class Result:
    """A finished call: its last job state, the files saved ({role: Path}), its text output and recipe."""

    def __init__(self, job: dict, outputs: dict[str, Path], text: str | None):
        self.job, self.outputs, self.text = job, outputs, text
        self.recipe = (job.get('result') or {}).get('recipe') or {}

    @property
    def id(self) -> str:
        return self.job['id']

    def __repr__(self):
        return f"Result({self.id}, outputs={sorted(self.outputs)}, text={'yes' if self.text is not None else 'no'})"


def _suffix(mime: str | None) -> str:
    return {'text/plain': '.txt', 'image/png': '.png', 'application/json': '.json', 'audio/flac': '.flac'}.get(
        mime or '', mimetypes.guess_extension(mime or '') or '.bin')


class Queue:
    """One app's or script's way into Machine Queue (see the module docstring)."""

    RETRY_SECONDS = 600

    def __init__(self, machines: Machines):
        self.machines = machines

    @classmethod
    def from_config(cls, cfg: dict) -> 'Queue':
        return cls(Machines.from_config(cfg))

    def _client(self, job_id: str):
        return self.machines.for_job(job_id)

    # discovery
    def tools(self) -> list[dict]:
        return self.machines.tools()

    def targets(self, tool: str, requires: dict | None = None, arguments: dict | None = None) -> dict:
        return self.machines.targets(tool, requires, arguments)

    def status(self) -> dict:
        """This machine's queue: pools, machines, engines and recent jobs (GET /api/state)."""
        return patiently(lambda: self.machines.own.call('GET', '/api/state'), self.RETRY_SECONDS)

    # one job
    def submit(self, tool: str, payload: dict | None = None, *, files: dict | None = None, **fields) -> dict:
        """Submit a tool call: payload, input files ({name: path or bytes}) and queue fields (pool, requires,
        name, purpose, idempotency_key, client_ref, retention, timeout_seconds, ...). Returns the job; its ID
        carries the pool when it went through the gateway."""
        arguments = {k: v for k, v in fields.items() if v is not None}
        if payload is not None:
            arguments['payload'] = payload
        if files:
            files = {name: data if isinstance(data, (bytes, bytearray)) else Path(data) for name, data in files.items()}
        return self.machines.call(tool, arguments, files)

    def job(self, job_id: str) -> dict:
        return patiently(lambda: self._client(job_id).call('GET', f'/api/jobs/{job_id}'), self.RETRY_SECONDS)

    def wait(self, job_id: str, *, timeout: float | None = None, poll: float = 1.0,
             on_progress: Callable[[dict], None] | None = None, stop: Callable[[dict], bool] | None = None) -> dict:
        """Wait until the job ends; on_progress(job) sees each state while it runs."""
        return wait(self._client(job_id), job_id, poll=poll, timeout=timeout, on_state=on_progress, stop=stop)

    def fetch(self, job: dict | str, dest: Path | str, roles: list[str] | None = None) -> dict[str, Path]:
        """Download the job's artifacts (all, or these roles) into folder dest, each checked against its SHA-256.
        Files are named <job>-<role><suffix> (a second artifact of a role gets -2, -3, ...; the suffix is the
        artifact's own file name's when it has one)."""
        state = self.job(job) if isinstance(job, str) else job
        dest = Path(dest)
        dest.mkdir(parents=True, exist_ok=True)
        client, saved, seen = self._client(state['id']), {}, {}
        stem = state['id'].replace(':', '-')
        for art in all_artifacts(state):
            role = art['role']
            if roles is not None and role not in roles:
                continue
            seen[role] = seen.get(role, 0) + 1
            key = role if seen[role] == 1 else f'{role}-{seen[role]}'
            suffix = Path(art["filename"]).suffix if art.get("filename") else _suffix(art.get("mime"))
            path = dest / f'{stem}-{key}{suffix}'
            patiently(lambda ref=art['blob'], path=path: client.download(ref, path), self.RETRY_SECONDS)
            saved[key] = path
        return saved

    def text(self, job: dict | str) -> str | None:
        """A job's text output: its recipe's "text", else its first text/plain artifact."""
        state = self.job(job) if isinstance(job, str) else job
        recipe = (state.get('result') or {}).get('recipe') or {}
        if isinstance(recipe.get('text'), str):
            return recipe['text']
        for art in all_artifacts(state):
            if art.get('mime') == 'text/plain':
                import tempfile
                with tempfile.TemporaryDirectory() as tmp:
                    path = Path(tmp) / 'text.txt'
                    patiently(lambda: self._client(state['id']).download(art['blob'], path), self.RETRY_SECONDS)
                    return path.read_text(encoding='utf-8')
        return None

    def ack(self, job_id: str) -> None:
        """Tell the queue the outputs are safe here; it may delete them."""
        ack(self._client(job_id), job_id, self.RETRY_SECONDS)

    def cancel(self, job_id: str, *, wait_seconds: float = 0) -> dict:
        """Cancel a queued or running job; with wait_seconds, wait for it to end."""
        state = patiently(lambda: self._client(job_id).call('POST', f'/api/jobs/{job_id}/control', {'action': 'cancel'}),
                          self.RETRY_SECONDS)
        if wait_seconds:
            state = self.wait(job_id, timeout=wait_seconds)
        return state

    def call(self, tool: str, payload: dict | None = None, *, files: dict | None = None, wait: bool = True,
             timeout: float | None = None, dest: Path | str | None = None, keep: bool = False,
             on_progress: Callable[[dict], None] | None = None, **fields) -> Result | dict:
        """Submit, wait, fetch and acknowledge in one step. Returns a Result (outputs saved under dest, or
        only the text when no dest is given), or the submitted job when wait is False. Raises JobFailed when
        the job does not succeed, TimeoutError after timeout (the job goes on; cancel it if unwanted).
        keep=True leaves the outputs unacknowledged in the queue."""
        job = self.submit(tool, payload, files=files, **fields)
        if not wait:
            return job
        state = self.wait(job['id'], timeout=timeout, on_progress=on_progress)
        if state['state'] != 'succeeded':
            raise JobFailed(state)
        outputs = self.fetch(state, dest) if dest is not None else {}
        text = self.text(state)
        if not keep:
            self.ack(state['id'])
        return Result(state, outputs, text)


__all__ = ['Client', 'CoordinatorError', 'JobFailed', 'Machines', 'Pooled', 'Queue', 'Result', 'STUCK', 'TERMINAL',
           'ack', 'all_artifacts', 'artifacts', 'client', 'connect', 'default_config', 'download', 'load_config',
           'patiently', 'refused_connection', 'unreachable', 'wait']

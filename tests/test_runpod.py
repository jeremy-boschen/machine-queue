"""runpod-render: the pod agent, pod renting and the blender.render@1 handler, against a fake RunPod API and a
real agent on localhost running a fake Blender. Nothing here reaches RunPod or spends money."""
import hashlib
import io
import json
import sys
import tarfile
import threading
from http.server import ThreadingHTTPServer
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / 'sdk')]
from mq_engine import Cancelled, TaskFailed, Uncertain  # noqa: E402
from engines.runpod_backend import agent as agent_mod, billing  # noqa: E402
from engines.runpod_backend.api import Agent, ApiError  # noqa: E402
from engines.runpod_backend.pods import Pods  # noqa: E402
from engines import runpod_engine  # noqa: E402

posix_only = pytest.mark.skipif(sys.platform == 'win32', reason='the agent runs in a Linux pod')
TOKEN = 't' * 40

FAKE_BLENDER = r'''#!/usr/bin/env python3
import json, os, sys, time
job = json.loads(sys.argv[sys.argv.index('--') + 1])
script = sys.argv[sys.argv.index('--python') + 1]
assert os.path.isfile(script) and os.path.isfile(os.path.join(job['assets_dir'], 'scene.blend'))
if job.get('fail'):
    print('Error: scene broken'); sys.exit(3)
os.makedirs(job['out_dir'], exist_ok=True)
for f in job['frames']:
    open(os.path.join(job['out_dir'], f'f{f:04d}.exr'), 'wb').write(f'frame {f} spp {job.get("spp")} {job["device"]}'.encode())
    print(f'RENDER_SECONDS {1.5 + f}', flush=True)
    time.sleep(job.get('sleep', 0))
open(os.path.join(job['out_dir'], 'notes.json'), 'w').write(json.dumps(sorted(os.listdir(job['assets_dir']))))
'''


@pytest.fixture
def pod_agent(tmp_path, monkeypatch):
    blender = tmp_path / 'blender'
    blender.write_text(FAKE_BLENDER)
    blender.chmod(0o755)
    monkeypatch.setattr(agent_mod, 'BLENDER', str(blender))
    monkeypatch.setattr(agent_mod, 'device', lambda: 'OPTIX')
    monkeypatch.setattr(agent_mod, 'gpu_name', lambda: 'NVIDIA GeForce RTX 5090, 32607 MiB')
    a = agent_mod.Agent(tmp_path / 'pod', TOKEN)
    server = ThreadingHTTPServer(('127.0.0.1', 0), agent_mod.handler(a))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield a, f'http://127.0.0.1:{server.server_address[1]}'
    a.token = None
    server.shutdown()


def sha(data):
    return hashlib.sha256(data).hexdigest()


class FakeRunPod:
    def __init__(self, fail_create=None):
        self.live, self.created, self.deleted, self.fail_create = {}, [], [], fail_create
        self.spent = 1.23

    def create_pod(self, body):
        if self.fail_create:
            raise ApiError(400, self.fail_create)
        pid = f'pod{len(self.created)}'
        self.created.append(body)
        self.live[pid] = {'id': pid, 'name': body['name'], 'status': 'PROVISIONING', 'cost': 0.69,
                          'dataCenterId': 'EUR-NO-1', 'polls': 0}
        return dict(self.live[pid])

    def pod(self, pid):
        p = self.live[pid]
        p['polls'] += 1
        p['status'] = 'RUNNING' if p['polls'] > 1 else 'STARTING'
        return dict(p)

    def pods(self):
        return list(self.live.values())

    def delete_pod(self, pid):
        self.deleted.append(pid)
        self.live.pop(pid, None)

    def month_spend(self):
        import time
        return self.spent, {'startTime': time.strftime('%Y-%m-01T00:00:00Z', time.gmtime())}


class FakeJob:
    def __init__(self, tmp, payload, inputs, ext=None, jid='worker-gpu:j1'):
        self.id, self.payload, self.ext = jid, payload, ext or {}
        self.work_dir = tmp / 'work' / 'j1'
        self.work_dir.mkdir(parents=True)
        self.inputs = {}
        for name, data in inputs.items():
            p = tmp / 'inputs' / name
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(data)
            self.inputs[name] = p
        self.artifacts, self.logs, self.progressed, self.cancelled = [], [], [], False

    def input_path(self, name):
        if name not in self.inputs:
            raise TaskFailed(f'missing input {name!r}')
        return self.inputs[name]

    def ext_params(self, implementation, version=1):
        return dict((self.ext.get(implementation) or {}).get('params') or {})

    def check(self):
        if self.cancelled:
            raise Cancelled('cancelled')

    def progress(self, message, **kw):
        self.progressed.append(message)

    def log(self, text):
        self.logs.append(text)

    def artifact(self, source, role, mime, **meta):
        data = source if isinstance(source, bytes) else Path(source).read_bytes()
        self.artifacts.append({'role': role, 'mime': mime, 'data': data})


def renderer(tmp_path, url, api=None, pod=None, **kw):
    """pod: the local agent standing in for every pod; it takes each new pod's token, as a real pod's env would."""
    api = api or FakeRunPod()

    def agent(_url, token):
        if pod is not None:
            pod.token = token
        return Agent(url, token)
    pods = Pods(api, tmp_path / 'state', 'ghcr.io/x/mq-runpod-blender:agent-test', sleep=lambda s: None,
                agent=agent, start_timeout=60, **kw)
    return runpod_engine.Renderer(pods, tmp_path / 'state', 'NVIDIA GeForce RTX 5090', 'COMMUNITY',
                                  sleep=lambda s: None), api


def unpack(artifacts):
    files = {}
    for a in artifacts:
        if a['role'] != 'frames':
            continue
        with tarfile.open(fileobj=io.BytesIO(a['data'])) as tar:
            manifest = json.loads(tar.extractfile('MANIFEST.json').read())
            for name, entry in manifest['files'].items():
                data = tar.extractfile(name).read()
                assert sha(data) == entry['sha256'] and len(data) == entry['bytes']
                files[name] = data
    return files


# -- the agent ------------------------------------------------------------

@posix_only
def test_agent_refuses_requests_without_its_token(pod_agent):
    _, url = pod_agent
    with pytest.raises(ApiError) as e:
        Agent(url, 'wrong' * 10).health()
    assert e.value.status == 401


@posix_only
def test_agent_keeps_only_files_that_match_their_hash(pod_agent, tmp_path):
    a, url = pod_agent
    client = Agent(url, TOKEN)
    f = tmp_path / 'scene.blend'
    f.write_bytes(b'BLENDER-scene')
    with pytest.raises(ApiError) as e:
        client.put('0' * 64, f)
    assert e.value.status == 400 and not client.has('0' * 64)
    client.put(sha(b'BLENDER-scene'), f)
    assert client.has(sha(b'BLENDER-scene'))


@posix_only
def test_agent_refuses_a_job_whose_files_are_not_there(pod_agent):
    _, url = pod_agent
    with pytest.raises(ApiError) as e:
        Agent(url, TOKEN).start({'id': 'j', 'scene': '1' * 64, 'script': '2' * 64, 'frames': [0]})
    assert e.value.status == 409


@posix_only
@pytest.mark.parametrize('name', ['../x.py', 'scene.blend', '.hidden', 'out'])
def test_agent_refuses_unsafe_file_names(pod_agent, tmp_path, name):
    _, url = pod_agent
    client = Agent(url, TOKEN)
    f = tmp_path / 'f'
    f.write_bytes(b'x')
    client.put(sha(b'x'), f)
    with pytest.raises(ApiError) as e:
        client.start({'id': 'j', 'scene': sha(b'x'), 'script': sha(b'x'), 'assets': {name: sha(b'x')}, 'frames': [0]})
    assert e.value.status == 400


# -- renting pods -----------------------------------------------------------

def test_no_stock_fails_the_job_without_trying_another_card(tmp_path):
    api = FakeRunPod(fail_create='There are no longer any instances available with the requested specifications.')
    pods = Pods(api, tmp_path, 'img', sleep=lambda s: None)
    with pytest.raises(TaskFailed, match='could not rent a NVIDIA GeForce RTX 5090 on COMMUNITY'):
        pods.acquire('NVIDIA GeForce RTX 5090', 'COMMUNITY')
    assert len(api.live) == 0


def test_a_pod_that_never_gets_ready_is_deleted(tmp_path):
    api = FakeRunPod()
    clock = iter(range(0, 100000, 100))
    pods = Pods(api, tmp_path, 'img', sleep=lambda s: None, start_timeout=1000, clock=lambda: next(clock),
                agent=lambda url, token: Agent('http://127.0.0.1:9', token))
    with pytest.raises(TaskFailed, match='not ready'):
        pods.acquire('NVIDIA GeForce RTX 5090', 'COMMUNITY')
    assert api.deleted == ['pod0'] and pods.pods == {}


def test_reaper_deletes_idle_pods_and_only_reports_strays(tmp_path):
    api = FakeRunPod()
    now = [1000.0]
    pods = Pods(api, tmp_path, 'img', keep_warm=180, clock=lambda: now[0])
    pid = pods.create('NVIDIA GeForce RTX 5090', 'COMMUNITY')
    pods.release(pid)
    api.live['other'] = {'id': 'other', 'name': 'mq-runpod-lost', 'status': 'RUNNING'}
    api.live['mine'] = {'id': 'mine', 'name': 'jupyter', 'status': 'RUNNING'}
    assert pods.reap() == ['other'] and api.deleted == []
    now[0] += 181
    pods.reap()
    assert api.deleted == [pid] and set(api.live) == {'other', 'mine'}


def test_a_restart_does_not_trust_pods_to_be_busy(tmp_path):
    api = FakeRunPod()
    pods = Pods(api, tmp_path, 'img')
    pid = pods.create('NVIDIA GeForce RTX 5090', 'COMMUNITY')
    again = Pods(api, tmp_path, 'img')
    assert again.pods[pid]['busy'] is False and again.claim(pid) and not again.claim(pid)


def test_pods_record_keeps_tokens_out_of_status(tmp_path):
    pods = Pods(FakeRunPod(), tmp_path, 'img')
    pid = pods.create('NVIDIA GeForce RTX 5090', 'COMMUNITY')
    assert 'token' in json.loads((tmp_path / 'pods.json').read_text())[pid]
    assert 'token' not in pods.public()[pid]


# -- blender.render@1 ---------------------------------------------------------

@posix_only
def test_renders_a_chunk_and_returns_hash_checked_frames(tmp_path, pod_agent):
    a, url = pod_agent
    r, api = renderer(tmp_path, url, pod=a)
    job = FakeJob(tmp_path, {'frames': [3, 4, 5], 'args': {'spp': 64}, 'names': {'script': 'render2.py', 'asset1': 'comp2.py'}},
                  {'scene': b'BLENDER', 'script': b'print(1)', 'asset1': b'# comp'})
    result = r.run(job)
    files = unpack(job.artifacts)
    assert files['f0004.exr'] == b'frame 4 spp 64 OPTIX'
    assert json.loads(files['notes.json']) == ['comp2.py', 'out', 'render2.py', 'scene.blend']
    report = json.loads(next(a['data'] for a in job.artifacts if a['role'] == 'report'))
    assert report['files'] == 4 and report['mean_frame_s'] == 5.5 and report['gpu'].startswith('NVIDIA GeForce RTX 5090')
    assert result['runpod']['pod'] == 'pod0'
    body = api.created[0]
    assert body['gpu'] == {'id': 'NVIDIA GeForce RTX 5090', 'count': 1} and body['cloud'] == 'COMMUNITY'
    assert body['ports'] == ['8765/http'] and len(body['env']['MQ_AGENT_TOKEN']) >= 32


@posix_only
def test_the_next_chunk_reuses_the_warm_pod_and_its_uploads(tmp_path, pod_agent):
    a, url = pod_agent
    r, api = renderer(tmp_path, url, pod=a)
    inputs = {'scene': b'BLENDER', 'script': b'print(1)'}
    r.run(FakeJob(tmp_path / 'a', {'frames': [0, 1]}, inputs, jid='j1'))
    second = FakeJob(tmp_path / 'b', {'frames': [2, 3]}, inputs, jid='j2')
    r.run(second)
    assert len(api.created) == 1
    assert not any('Uploading' in m for m in second.progressed)
    assert set(unpack(second.artifacts)) == {'f0002.exr', 'f0003.exr', 'notes.json'}


@posix_only
def test_a_job_names_its_card_and_cloud(tmp_path, pod_agent):
    a, url = pod_agent
    r, api = renderer(tmp_path, url, pod=a)
    r.run(FakeJob(tmp_path, {'frames': [0]}, {'scene': b'B', 'script': b's'},
                  ext={'mq-runpod': {'v': 1, 'params': {'gpu': 'NVIDIA GeForce RTX 4090', 'cloud': 'SECURE'}}}))
    assert api.created[0]['gpu']['id'] == 'NVIDIA GeForce RTX 4090' and api.created[0]['cloud'] == 'SECURE'


@posix_only
def test_a_blender_error_fails_the_job_with_its_log_and_drops_the_pod(tmp_path, pod_agent):
    a, url = pod_agent
    r, api = renderer(tmp_path, url, pod=a)
    job = FakeJob(tmp_path, {'frames': [0], 'args': {'fail': True}}, {'scene': b'B', 'script': b's'})
    with pytest.raises(TaskFailed, match='Blender exited 3'):
        r.run(job)
    assert 'scene broken' in '\n'.join(job.logs)
    assert api.deleted == ['pod0']


@posix_only
def test_cancelling_stops_the_render_and_drops_the_pod(tmp_path, pod_agent):
    a, url = pod_agent
    r, api = renderer(tmp_path, url, pod=a)
    job = FakeJob(tmp_path, {'frames': [0, 1, 2], 'args': {'sleep': 5}}, {'scene': b'B', 'script': b's'})
    orig = job.progress

    def progress(message, **kw):
        orig(message, **kw)
        if message.startswith('Rendering'):
            job.cancelled = True
    job.progress = progress
    with pytest.raises(Cancelled):
        r.run(job)
    assert api.deleted == ['pod0'] and job.id not in a.jobs


def test_bad_params_and_names_fail_before_renting(tmp_path):
    r, api = renderer(tmp_path, 'http://127.0.0.1:9')
    with pytest.raises(TaskFailed, match='COMMUNITY or SECURE'):
        r.run(FakeJob(tmp_path / 'a', {'frames': [0]}, {'scene': b'B', 'script': b's'},
                      ext={'mq-runpod': {'params': {'cloud': 'SPOT'}}}))
    with pytest.raises(TaskFailed, match='no asset2 input'):
        r.run(FakeJob(tmp_path / 'b', {'frames': [0], 'names': {'asset2': 'x.py'}}, {'scene': b'B', 'script': b's'}))
    assert api.created == []


def test_recovery_without_a_pod_record_is_uncertain(tmp_path):
    r, api = renderer(tmp_path, 'http://127.0.0.1:9')
    (r.records / 'j1.json').write_text(json.dumps({'pod': 'gone', 'spec': {}}))
    with pytest.raises(Uncertain, match='no longer recorded'):
        r.recover(FakeJob(tmp_path, {'frames': [0]}, {'scene': b'B', 'script': b's'}, jid='j1'))


# -- image tag and billing ----------------------------------------------------

def test_image_tag_matches_the_build_workflow():
    workflow = (ROOT / '.github/workflows/runpod-images.yml').read_text()
    assert 'cat docker/runpod-blender/Dockerfile engines/runpod_backend/agent.py | sha256sum | cut -c1-16' in workflow
    data = b''.join((ROOT / f).read_bytes() for f in runpod_engine.IMAGE_FILES)
    assert runpod_engine.image_tag() == 'agent-' + hashlib.sha256(data).hexdigest()[:16]


def test_billing_writes_the_pools_actual_spend(tmp_path):
    figures = billing.refresh(tmp_path, FakeRunPod())
    saved = json.loads((tmp_path / 'billing' / 'runpod-render.json').read_text())
    assert saved['spent_cents'] == 123 == figures['spent_cents'] and 'RunPod' in saved['source']


def test_contract_is_valid_and_offered():
    from machine_queue.offers import contract
    c = contract('blender.render@1')
    assert c['inputs']['scene']['required'] and c['inputs']['script']['required']
    assert runpod_engine.offer('NVIDIA GeForce RTX 5090')['ext'] == {'mq-runpod': 1}


@posix_only
def test_a_warm_pod_whose_agent_died_is_replaced(tmp_path, pod_agent):
    a, url = pod_agent
    r, api = renderer(tmp_path, url, pod=a)
    inputs = {'scene': b'B', 'script': b's'}
    r.run(FakeJob(tmp_path / 'a', {'frames': [0]}, inputs, jid='j1'))
    r.pods.pods['pod0']['token'] = 'stale' * 10   # the agent now refuses it, as a dead one would fail
    r.pods.agent_cls = (lambda make: (lambda u, tok: make(u, tok) if tok != 'stale' * 10 else Agent('http://127.0.0.1:9', tok)))(r.pods.agent_cls)
    r.run(FakeJob(tmp_path / 'b', {'frames': [1]}, inputs, jid='j2'))
    assert api.deleted == ['pod0'] and len(api.created) == 2

import copy
import hashlib
import io
import json
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from machine_queue.models import EngineRegistration, TaskSpec
from machine_queue.store import Store
from machine_queue.server import create_app
from machine_queue.gateway import Gateway, create_gateway_app
from engines.modal_backend.controller import Controller
from engines.modal_backend.assets import Assets, validate_catalog
from engines.modal_backend.core import Ledger, atomic_json
from mq_engine import TaskFailed, Uncertain

ROOT = Path(__file__).resolve().parents[1]
POLICY = {'implementation': 'mq-modal-comfy', 'default_pipeline': 'a', 'max_jobs': 3, 'max_seconds': 120, 'max_wait_seconds': 300}
GRAPH = {'1': {'class_type': 'EmptyImage', 'inputs': {}}}


def catalog():
    return json.loads((ROOT / 'engines/modal_backend/pipelines.json').read_text())


def registration():
    return EngineRegistration(version='test', remote_batching=POLICY, tasks=[{
        'task': 'comfy.workflow@1', 'description': 'Cloud workflows', 'resources': 'remote',
        'offer': {'implementation': 'mq-modal-comfy', 'revision': 1, 'ext': {'mq-modal-comfy': 1}}}])


@pytest.fixture
def store(tmp_path):
    s = Store(tmp_path / 'queue.sqlite', {'blob_dir': tmp_path / 'blobs'})
    s.add_pool('modal-render', {'concurrent': 1, 'budget': 800})
    s.add_engine('modal-render', 'modal-render')
    s.register_engine('modal-render', registration())
    return s


def spec(pipeline='a', **kw):
    return TaskSpec(task='comfy.workflow@1', name='cloud test', purpose='Verify bounded cloud scheduling',
        pool='modal-render', payload={'graph': GRAPH}, cost_estimate_cents=20, cost_cap_cents=110,
        ext={'mq-modal-comfy': {'v': 1, 'params': {'pipeline': pipeline}}}, **kw)


def take(s):
    job = s.claim_task('modal-render')
    assert job is not None
    s.finish_task('modal-render', job['id'], job['lease'], 'succeeded', {'cost_cents': 1})
    return job['id']


def test_bounded_batch_keeps_compatible_work_then_yields(store):
    a = store.submit(spec(), 'test')
    b = store.submit(spec('b'), 'test')
    same = [store.submit(spec(), 'test') for _ in range(4)]
    assert [take(store) for _ in range(4)] == [a['id'], same[0]['id'], same[1]['id'], b['id']]


def test_batch_respects_operator_priority_and_dependency(store):
    a = store.submit(spec(), 'test'); take(store)
    b = store.submit(spec('b'), 'test')
    c = store.submit(spec(), 'test')
    with store.tx() as db:
        db.execute('UPDATE jobs SET priority=5 WHERE id=?', (b['id'],))
    assert take(store) == b['id']
    held = store.submit(spec(held=True), 'test')
    blocked = store.submit(spec('b', depends_on=[held['id']]), 'test')
    assert take(store) == c['id']
    assert store.claim_task('modal-render') is None


def test_old_eligible_work_and_elapsed_batch_override_affinity(store):
    store.submit(spec(), 'test'); take(store)
    b = store.submit(spec('b'), 'test')
    store.submit(spec(), 'test')
    with store.tx() as db:
        db.execute('UPDATE jobs SET created=? WHERE id=?', (time.time()-301, b['id']))
    assert take(store) == b['id']


def test_remote_batch_state_survives_restart_and_concurrency_is_global(store):
    a = store.submit(spec(), 'test'); b = store.submit(spec(), 'test')
    first = store.claim_task('modal-render')
    assert store.claim_task('modal-render') is None
    store.finish_task('modal-render', first['id'], first['lease'], 'succeeded', {'cost_cents': 1})
    with store.tx() as db:
        row = db.execute("SELECT value FROM settings WHERE key='remote-batch:modal-render'").fetchone()
        assert json.loads(row[0])['count'] == 1
    assert take(store) == b['id']


def test_both_gateways_route_one_pool_to_one_owner(store, tmp_path):
    gpu_host = Store(tmp_path/'worker-gpu-host.sqlite', {'blob_dir': tmp_path/'worker-gpu-host-blobs'})
    clients = {name: TestClient(create_app(s), headers={'Authorization': 'Bearer '+s.token('gateway', 'operator')})
               for name, s in [('worker-mac', store), ('worker-gpu-host', gpu_host)]}
    ids = []
    for host in ('worker-mac', 'worker-gpu-host'):
        gateway = Gateway({'host': host, 'hosts': {n: {'token': 'test'} for n in clients}}, tmp_path, clients)
        c = TestClient(create_gateway_app(gateway, 'test'), headers={'Authorization': 'Bearer test'})
        response = c.post('/api/jobs', json=spec().model_dump())
        assert response.status_code == 201, response.text
        job = response.json()
        assert job['host'] == 'worker-mac'
        ids.append(job['id'].split(':')[-1])
    assert [take(store), take(store)] == ids
    assert gpu_host.snapshot()['jobs'] == []


class Adapter:
    def __init__(self, root):
        self.ledger = Ledger(root/'budget.sqlite'); self.calls = []
    def run(self, job):
        self.calls.append('run'); return {}
    def recover(self, job):
        self.calls.append('recover'); return {}


class Preparation:
    def __init__(self, error=None): self.calls = []; self.error = error
    def prepare(self, name, manifest, **kw):
        self.calls.append(name)
        if self.error: raise self.error
    def cleanup_retrieved(self): pass


def job(root, pipeline='native-smoke-v1'):
    s = spec(pipeline).model_dump()
    return SimpleNamespace(id='11111111-1111-4111-8111-111111111111', spec=s, payload=s['payload'],
                           check=lambda: None, progress=lambda *a, **k: None)


def test_preparation_precedes_gpu_and_recovery_never_prepares(tmp_path):
    adapter, assets = Adapter(tmp_path), Preparation()
    c = Controller(tmp_path, catalog(), adapter, assets)
    j = job(tmp_path)
    c.run(j)
    assert assets.calls == ['native-smoke-v1'] and adapter.calls == ['run']
    atomic_json(tmp_path/(j.id+'.json'), {'call_id': 'same-call'})
    c.recover(j)
    assert adapter.calls == ['run', 'recover'] and len(assets.calls) == 1


def test_missing_assets_and_unknown_pipeline_never_start_gpu(tmp_path):
    adapter = Adapter(tmp_path)
    c = Controller(tmp_path, catalog(), adapter, Preparation(ValueError('missing source')))
    with pytest.raises(ValueError): c.run(job(tmp_path))
    assert c.states['native-smoke-v1']['phase'] == 'blocked'
    with pytest.raises(TaskFailed): c.run(job(tmp_path, 'not-installed'))
    assert adapter.calls == []


def test_catalog_rejects_conflicting_weights_unpinned_urls_and_runtime_drift(tmp_path):
    cat = catalog()
    cat['pipelines']['other'] = copy.deepcopy(cat['pipelines']['video-ref2va-v1'])
    cat['pipelines']['other']['models']['files'][0]['sha256'] = '0'*64
    with pytest.raises(ValueError, match='conflicting'): validate_catalog(cat)
    cat = catalog(); cat['pipelines']['video-ref2va-v1']['models']['files'][0]['url'] = 'https://huggingface.co/a/b/resolve/main/model'
    with pytest.raises(ValueError, match='pin'): validate_catalog(cat)
    cat = catalog(); cat['pipelines']['native-smoke-v1']['runtime_sha256'] = '0'*64
    with pytest.raises(ValueError, match='runtime differs'): Controller(tmp_path, cat, Adapter(tmp_path), Preparation())


def test_ready_models_do_not_start_download_or_gpu(tmp_path):
    manifest = catalog()['pipelines']['video-ref2va-v1']['models']
    volume = SimpleNamespace(read_file=lambda _: iter([json.dumps(manifest).encode()]))
    provider = SimpleNamespace(Volume=SimpleNamespace(from_name=lambda *a, **k: volume))
    assets = Assets(tmp_path, Ledger(tmp_path/'budget.sqlite'), provider)
    assets.prepare('video', manifest)
    assert assets.ledger.summary()['reserved_usd'] == 0


def test_general_public_download_is_bounded_and_does_not_replace_global_catalog(tmp_path, monkeypatch):
    from engines.modal_backend.stage_public import download_script
    import urllib.request
    data = b'weights'
    entry = {'path': 'vae/model', 'bytes': len(data), 'sha256': hashlib.sha256(data).hexdigest(),
             'url': 'https://huggingface.co/a/b/resolve/'+'a'*40+'/model'}
    monkeypatch.setattr(urllib.request, 'urlopen', lambda *a, **k: io.BytesIO(data))
    (tmp_path/'manifest.json').write_text('{"files": []}')
    exec(compile(download_script({'files': [entry]}, tmp_path, 'receipt.json'), '<download>', 'exec'), {})
    assert json.loads((tmp_path/'manifest.json').read_text()) == {'files': []}
    assert (tmp_path/'receipt.json').exists()
    (tmp_path/'vae/model').unlink()
    monkeypatch.setattr(urllib.request, 'urlopen', lambda *a, **k: io.BytesIO(data*2))
    with pytest.raises(ValueError, match='exceeds'): exec(compile(download_script({'files':[entry]},tmp_path),'x','exec'),{})


def test_unknown_cpu_submission_is_uncertain_and_never_retried(tmp_path):
    attempts = []
    def create(*a, **kw):
        attempts.append(kw)
        raise ConnectionError('lost response')
    provider = SimpleNamespace(
        Volume=SimpleNamespace(from_name=lambda *a, **kw: object()),
        App=SimpleNamespace(lookup=lambda *a, **kw: object()),
        Image=SimpleNamespace(debian_slim=lambda **kw: object()),
        Sandbox=SimpleNamespace(create=create))
    assets = Assets(tmp_path, Ledger(tmp_path/'budget.sqlite'), provider)
    for _ in range(2):
        with pytest.raises(Uncertain): assets.download('same', [], lambda: None, lambda _: None)
    assert len(attempts) == 1
    assert attempts[0]['cpu'] == (2, 2) and attempts[0]['memory'] == (256, 256)
    assert assets.ledger.summary()['reserved_usd'] == .25


def test_idle_cleanup_only_removes_verified_retrieved_jobs_after_grace(tmp_path, monkeypatch):
    from engines.modal_backend import admin
    calls = []
    monkeypatch.setattr(admin, 'cleanup', lambda jid: calls.append(jid))
    atomic_json(tmp_path/'old.json', {'retrieved_at': time.time()-3601})
    atomic_json(tmp_path/'fresh.json', {'retrieved_at': time.time()})
    atomic_json(tmp_path/'uncertain.json', {'state': 'submitting'})
    assets = Assets(tmp_path, Ledger(tmp_path/'budget.sqlite'),
        SimpleNamespace(Volume=SimpleNamespace(from_name=lambda *a, **kw: None)))
    assets.cleanup_retrieved(); assets.cleanup_retrieved()
    assert calls == ['old']
    assert json.loads((tmp_path/'old.json').read_text())['cleaned_at']


def test_batch_time_limit_yields_to_older_other_pipeline(store):
    store.submit(spec(), 'test'); take(store)
    other = store.submit(spec('b'), 'test')
    store.submit(spec(), 'test')
    with store.tx() as db:
        key='remote-batch:modal-render'
        saved=json.loads(db.execute('SELECT value FROM settings WHERE key=?',(key,)).fetchone()[0])
        saved['started']=time.time()-121
        db.execute('UPDATE settings SET value=? WHERE key=?',(json.dumps(saved),key))
    assert take(store)==other['id']


def test_cost_sync_only_updates_terminal_jobs_with_existing_stopped_evidence(store, tmp_path):
    from engines.modal_backend.accounting import sync_costs
    completed = store.submit(spec(), 'test'); take(store)
    active = store.submit(spec(), 'test'); store.claim_task('modal-render')
    ledger = Ledger(tmp_path/'ledger.sqlite')
    for job in (completed, active):
        ledger.reserve(job['id'], 1.1, {})
        ledger.reconcile_stopped(job['id'], .05, {'stopped_verified': True, 'source': 'fixture', 'calculation': 'fixture bound'})
    assert sync_costs(store, ledger.path) == [completed['id']]
    assert sync_costs(store, ledger.path) == []
    assert store.get(completed['id'])['result']['cost_cents'] == 5
    assert store.get(active['id'])['state'] == 'running'
    assert store.get(active['id'])['result'] is None


def test_budget_uses_the_providers_actual_spend_without_holds(store, tmp_path):
    billing = tmp_path / 'billing'
    billing.mkdir()
    month = time.strftime('%Y-%m', time.gmtime())
    (billing / 'modal-render.json').write_text(json.dumps({'spent_cents': 790, 'month': month}))
    store.submit(spec(), 'test')
    assert store.claim_task('modal-render') is not None   # 790 actual < 800: no 110-cent hold added
    (billing / 'modal-render.json').write_text(json.dumps({'spent_cents': 801, 'month': month}))
    store.submit(spec(), 'test')
    assert store.claim_task('modal-render') is None       # over budget by Modal's own figure
    (billing / 'modal-render.json').write_text(json.dumps({'spent_cents': 801, 'month': '1999-01'}))
    assert store._billed('modal-render') is None          # last month's figure is not used


def test_ledger_admits_on_actual_spend_and_falls_back_without_a_figure(tmp_path):
    ledger = Ledger(tmp_path / 'budget.sqlite', allowance=20.0)
    for i in range(16):
        ledger.reserve(f'old-{i}', 1.10, {})
    with pytest.raises(ValueError, match='no Modal billing figure'):
        ledger.reserve('next', 1.10, {})
    month = time.strftime('%Y-%m', time.gmtime())
    atomic_json(tmp_path / 'billing.json', {'spent_usd': 4.98, 'month': month})
    assert ledger.reserve('next', 1.10, {})
    assert ledger.summary()['available_usd'] == pytest.approx(15.02)
    atomic_json(tmp_path / 'billing.json', {'spent_usd': 20.01, 'month': month})
    with pytest.raises(ValueError, match='Modal reports'):
        ledger.reserve('after', 1.10, {})


def test_vram_cap_must_be_a_sensible_number_of_gib(tmp_path):
    adapter = Adapter(tmp_path)
    c = Controller(tmp_path, catalog(), adapter, Preparation())
    for bad in (2, 500, '24', True):
        j = job(tmp_path)
        j.spec['ext']['mq-modal-comfy']['params']['vram_cap_gib'] = bad
        with pytest.raises(TaskFailed, match='vram_cap_gib'):
            c.run(j)
    j = job(tmp_path)
    j.spec['ext']['mq-modal-comfy']['params']['vram_cap_gib'] = 24
    c.run(j)
    assert j.cloud_vram_cap_gib == 24 and adapter.calls == ['run']

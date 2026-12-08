import json
import sys
from pathlib import Path
from types import SimpleNamespace
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / 'sdk')]
from engines.modal_backend.core import Ledger, relative_path, verify, digest, atomic_json
from engines.modal_backend.adapter import Adapter
from mq_engine import Uncertain, Cancelled, TaskFailed


@pytest.mark.parametrize('value', ['/etc/passwd', '../a', 'a/../../b', 'a\\b', 'C:/a', ''])
def test_paths_cannot_escape(value):
    with pytest.raises(ValueError):
        relative_path(value)


def test_budget_reservations_are_durable_idempotent_and_gross(tmp_path):
    path = tmp_path / 'budget.sqlite'
    ledger = Ledger(path)
    assert ledger.reserve('first', 4, {'gpu': 'L40S'})
    assert not Ledger(path).reserve('first', 4, {'gpu': 'L40S'})
    with pytest.raises(ValueError):
        ledger.reserve('first', 3, {})
    with pytest.raises(ValueError):
        ledger.reserve('second', 4.01, {})
    assert ledger.summary()['reserved_usd'] == 4


@pytest.mark.parametrize('dollars', [-1, 0, float('nan'), float('inf')])
def test_budget_refuses_invalid_numbers(tmp_path, dollars):
    with pytest.raises(ValueError):
        Ledger(tmp_path / 'ledger').reserve('x', dollars, {})


def test_artifact_corruption_detected(tmp_path):
    p = tmp_path / 'clip'
    p.write_bytes(b'abc')
    entry = {'bytes': 3, 'sha256': digest(p)}
    verify(p, entry)
    p.write_bytes(b'xyz')
    with pytest.raises(ValueError):
        verify(p, entry)


class Transport:
    def __init__(self, fail_spawn=False, fail_cancel=False):
        self.spawns = 0
        self.fail_spawn, self.fail_cancel = fail_spawn, fail_cancel
        self.cancelled = False
    def stage(self, job, request):
        pass
    def spawn(self, job_id, gpu=None):
        self.spawns += 1
        self.gpu = gpu
        if self.fail_spawn:
            raise ConnectionError('response lost')
        return 'fc-test'
    def cancel_and_confirm(self, call_id):
        if self.fail_cancel:
            raise ConnectionError('lost')
        self.cancelled = True
    def poll(self, call_id):
        return {'artifacts': [{'path': 'outputs/a.txt', 'bytes': 3,
                'sha256': 'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad',
                'role': 'output', 'mime': 'text/plain'}], 'recipe': {}}
    def download(self, job_id, remote, dest):
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(b'abc')
    def mark_retrieved(self, job_id):
        pass


def job(tmp_path, cancelled=False):
    return SimpleNamespace(id='6f3ca0b5-6b77-4f85-947a-f5bafce5be87', payload={'graph': {'1': {'class_type': 'EmptyImage', 'inputs': {}}}},
        spec={'cost_cap_cents': 190, 'pool': 'modal-render'}, inputs={}, work_dir=tmp_path, cancelled=cancelled,
        abort_reason='cancelled', artifact=lambda *a, **k: None, check=lambda: None)


def test_lost_spawn_response_never_retries_paid_side_effect(tmp_path):
    t = Transport(fail_spawn=True)
    a = Adapter(tmp_path, t)
    with pytest.raises(Uncertain):
        a.run(job(tmp_path))
    with pytest.raises(Uncertain):
        a.run(job(tmp_path))
    assert t.spawns == 1
    assert a.ledger.summary()['reserved_usd'] == 1.10


def test_duplicate_submission_recovers_existing_call(tmp_path):
    t = Transport()
    a = Adapter(tmp_path, t)
    a.run(job(tmp_path))
    a.run(job(tmp_path))
    assert t.spawns == 1


def test_cancel_reaches_remote_before_releasing_job(tmp_path):
    t = Transport()
    with pytest.raises(Cancelled):
        Adapter(tmp_path, t).run(job(tmp_path, True))
    assert t.cancelled


def test_unconfirmed_cancel_keeps_reservation(tmp_path):
    a = Adapter(tmp_path, Transport(fail_cancel=True))
    with pytest.raises(Uncertain):
        a.run(job(tmp_path, True))
    assert a.ledger.summary()['reserved_usd'] == 1.10


def test_budget_can_be_admitted_from_sdk_worker_threads(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    ledger = Ledger(tmp_path/'budget.sqlite')
    with ThreadPoolExecutor(max_workers=2) as threads:
        results = list(threads.map(lambda _: ledger.reserve('one', 1.9, {}), range(2)))
    assert sorted(results) == [False, True]
    assert ledger.summary()['reserved_usd'] == 1.9


def test_modal_poll_handles_sdk_builtin_timeout():
    from engines.modal_backend.adapter import ModalTransport
    class Wait:
        def get(self, **kwargs):
            raise TimeoutError()
    t = ModalTransport.__new__(ModalTransport)
    class ProviderTimeout(Exception): pass
    t.modal = SimpleNamespace(FunctionCall=SimpleNamespace(from_id=lambda _: Wait()),
        exception=SimpleNamespace(FunctionTimeoutError=ProviderTimeout, TimeoutError=ProviderTimeout))
    assert t.poll('existing-call') is None


def test_modal_requires_explicit_paid_pool(tmp_path):
    from mq_engine import TaskFailed
    j = job(tmp_path)
    j.spec.pop('pool')
    t = Transport()
    with pytest.raises(TaskFailed, match='explicit paid pool'):
        Adapter(tmp_path, t).run(j)
    assert t.spawns == 0


def test_known_remote_failure_does_not_depend_on_lagging_call_graph():
    from engines.modal_backend.adapter import ModalTransport
    from mq_engine import TaskFailed
    class RemoteFailure:
        def get(self, **kwargs):
            raise RuntimeError('render failed; inspect the project job manifest')
    class ProviderError(Exception): pass
    t = ModalTransport.__new__(ModalTransport)
    t.modal = SimpleNamespace(FunctionCall=SimpleNamespace(from_id=lambda _: RemoteFailure()),
        exception=SimpleNamespace(FunctionTimeoutError=ProviderError, TimeoutError=ProviderError,
                                  RemoteError=ProviderError, ExecutionError=ProviderError))
    with pytest.raises(TaskFailed):
        t.poll('same-call')


def test_only_verified_stopped_work_can_refine_a_hold(tmp_path):
    ledger = Ledger(tmp_path/'ledger')
    ledger.reserve('failed', 1.9, {})
    with pytest.raises(ValueError):
        ledger.reconcile_stopped('failed', .4, {'stopped_verified': False})
    ledger.reconcile_stopped('failed', .4, {'stopped_verified': True, 'source': 'provider app stopped',
        'calculation': 'verified wall interval times maximum configured rates plus egress'})
    assert ledger.summary()['reserved_usd'] == .4
    assert not ledger.reserve('failed', 1.9, {})


def test_public_staging_verifies_bytes_before_publishing_manifest(tmp_path, monkeypatch):
    import hashlib, io, urllib.request
    from engines.modal_backend.stage_public import download_script
    good = b'exact known public weights'
    manifest = {'files': [{'path': 'vae/selected.safetensors', 'public_path': 'vae/selected.safetensors',
                          'bytes': len(good), 'sha256': hashlib.sha256(good).hexdigest()}]}
    requests = []
    def source(url, **kwargs):
        requests.append(url)
        return io.BytesIO(good)
    monkeypatch.setattr(urllib.request, 'urlopen', source)
    exec(compile(download_script(manifest, tmp_path), '<staging>', 'exec'), {})
    assert json.loads((tmp_path/'manifest.json').read_text()) == manifest
    exec(compile(download_script(manifest, tmp_path), '<staging>', 'exec'), {})
    assert len(requests) == 1  # second staging verifies and reuses unchanged bytes
    assert '/e5eb578a89295337b8ff433a035929ce0279e0b6/' in requests[0]
    bad_dir = tmp_path/'corrupt'
    monkeypatch.setattr(urllib.request, 'urlopen', lambda *a, **k: io.BytesIO(b'corrupt'))
    with pytest.raises(ValueError, match='identity differs'):
        exec(compile(download_script(manifest, bad_dir), '<staging>', 'exec'), {})
    assert not (bad_dir/'manifest.json').exists()


def test_confirmed_early_remote_failure_retires_its_watchdog(tmp_path):
    from mq_engine import TaskFailed
    t=Transport();t.state={}
    def failed(_): raise TaskFailed('confirmed provider failure before initialization')
    t.poll=failed
    j=job(tmp_path)
    with pytest.raises(TaskFailed): Adapter(tmp_path,t).run(j)
    assert t.state[j.id]['phase']=='failed'


def test_a_job_picks_its_modal_gpu_without_redeploying(tmp_path):
    t = Transport()
    j = job(tmp_path)
    j.cloud_gpu = 'RTX-PRO-6000'
    Adapter(tmp_path, t).run(j)
    assert t.gpu == 'RTX-PRO-6000'   # per-call with_options override
    t2 = Transport()
    Adapter(tmp_path / 'b', t2).run(job(tmp_path / 'b'))
    assert t2.gpu is None             # the deployed default card
    j = job(tmp_path / 'c')
    j.cloud_gpu = 'GTX-1080'
    with pytest.raises(TaskFailed, match='unknown Modal GPU'):
        Adapter(tmp_path / 'c', Transport()).run(j)


def test_a_vram_cap_reaches_the_runtime_and_uncapped_requests_keep_their_fingerprint(tmp_path):
    staged = []
    class Staging(Transport):
        def stage(self, job, request): staged.append(request)
    j = job(tmp_path)
    j.cloud_vram_cap_gib = 24
    Adapter(tmp_path, Staging()).run(j)
    Adapter(tmp_path / 'b', Staging()).run(job(tmp_path / 'b'))
    assert staged[0]['vram_cap_gib'] == 24 and 'vram_cap_gib' not in staged[1]

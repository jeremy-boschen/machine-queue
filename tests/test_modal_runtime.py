import json
import sys
from pathlib import Path
import pytest
ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / 'sdk')]
from engines.modal_backend.runtime import validate_workflow, required_models, DiskJob
from engines.modal_backend.adapter import expected_media
from engines.modal_backend.report import simulate, report
from engines.modal_backend.core import digest


def test_native_workflow_only_and_safe_save_paths():
    validate_workflow({'1': {'class_type': 'EmptyImage', 'inputs': {}}})
    for graph in ({}, {'1': {'class_type': 'RunShell', 'inputs': {}}},
                  {'1': {'class_type': 'SaveVideo', 'inputs': {'filename_prefix': '../escape'}}}):
        with pytest.raises(ValueError): validate_workflow(graph)


def test_model_selection_is_selective_and_paths_are_safe():
    assert required_models({'1': {'inputs': {'unet_name': 'example-video.safetensors', 'prompt': 'secret'}}}) == {'diffusion_models/example-video.safetensors'}
    with pytest.raises(ValueError): required_models({'1': {'inputs': {'unet_name': '../escape'}}})


def test_disk_job_writes_integrity_manifest_after_durable_artifact(tmp_path):
    job = DiskJob({'job_id': 'id', 'payload': {}}, tmp_path, lambda _: None)
    job.artifact(b'abc', 'output', 'text/plain', node='1')
    e = job.artifacts[0]
    assert (tmp_path / e['path']).read_bytes() == b'abc'
    assert e['sha256'] == digest(tmp_path / e['path'])
    assert e['bytes'] == 3


def test_media_expectations_follow_native_video_output():
    payload = {'graph': {'1': {'class_type': 'ExampleVideoReferenceToVideo', 'inputs': {'width': 864, 'height': 480, 'length': 158}},
               '2': {'class_type': 'CreateVideo', 'inputs': {'fps': 24, 'audio': ['5', 0]}},
               '3': {'class_type': 'SaveVideo', 'inputs': {'video': ['2', 0]}}}}
    assert expected_media(payload, '3') == {'width': 864, 'height': 480, 'frames': 158, 'fps': 24, 'audio': True}


def test_warm_windows_are_not_double_counted():
    r = simulate([0, 120], [100, 100], 10, 300, 3.6)
    assert r['allocated_seconds'] == 520
    assert r['estimated_compute_usd'] == 0.52


def test_sparse_day_includes_repeated_cold_starts():
    r = simulate([0, 3600], [100, 100], 10, 20, 3.6)
    assert r['allocated_seconds'] == 260


def test_unknown_billing_remains_unknown_and_no_fake_p95():
    r = report([{'utc': '2000-01-01T13:00:00+00:00', 'local_submit': 10, 'review_ready': 20}])
    assert r['latency_seconds'] == {'min': 10, 'median': 10, 'max': 10}
    assert r['provider_reported_usd'] is None
    assert r['p95'] is None


def test_preflight_refuses_missing_stale_or_unfunded_account():
    from engines.modal_backend.release import validate_preflight
    now = 1000000
    valid = {'plan': 'Starter', 'workspace_usage_limit_usd': 100, 'workspace_spend_limit_usd': 70,
             'environment_budgets_enabled': False, 'checked_at': now, 'source': 'operator-dashboard',
             'rates_checked_at': now}
    validate_preflight(valid, now)
    for bad in ({}, {**valid, 'checked_at': 0}, {**valid, 'workspace_usage_limit_usd': 5},
                {**valid, 'environment_budgets_enabled': True}, {**valid, 'rates_checked_at': now+10}):
        with pytest.raises(ValueError): validate_preflight(bad, now)


def test_code_only_release_identity_excludes_runtime_but_tracks_dependency_layers(tmp_path, monkeypatch):
    from engines.modal_backend import release
    import shutil
    folder = Path(release.__file__).parent
    for name in ('deploy.py', 'worker-lock.txt', 'stack.json'):
        shutil.copyfile(folder/name, tmp_path/name)
    monkeypatch.setattr(release, '__file__', str(tmp_path/'release.py'))
    original = release.build_identity()
    p = tmp_path/'deploy.py'
    p.write_text(p.read_text().replace("'phase': 'initializing'", "'phase': 'starting'"))
    assert release.build_identity() == original
    p = tmp_path/'worker-lock.txt'
    p.write_text(p.read_text()+'\n# dependency change\n')
    assert release.build_identity() != original


def test_failed_graph_stops_the_private_comfy_child(tmp_path, monkeypatch):
    from engines.modal_backend.runtime import Runtime
    from engines.comfy_engine import Workflows
    from mq_engine import TaskFailed
    class Child:
        pid = 2147483647
        killed = False
        def poll(self): return None
        def kill(self): self.killed = True
        def wait(self, **kwargs): return -9
    child = Child()
    runtime = Runtime(scratch=tmp_path/'scratch', models=tmp_path/'models')
    runtime.process = child
    monkeypatch.setattr(runtime, 'start', lambda cap=None: object())
    def fail(*args): raise TaskFailed('fake renderer lost connection')
    monkeypatch.setattr(Workflows, '_run', fail)
    with pytest.raises(TaskFailed):
        runtime.run({'job_id':'test','payload':{'graph':{'1':{'class_type':'EmptyImage','inputs':{}}}}},tmp_path,lambda _:None)
    assert child.killed and runtime.process is None


def test_job_input_names_force_fresh_sampling_without_changing_input_bytes():
    from engines.modal_backend.runtime import JobClient
    class Client:
        def upload_image(self, data, name):
            assert data == b'unchanged'
            return name
    client=Client()
    assert JobClient(client,'a').upload_image(b'unchanged','hash.png') == 'a-hash.png'
    assert JobClient(client,'b').upload_image(b'unchanged','hash.png') == 'b-hash.png'


def test_audio_artifact_has_portable_mime_for_home_decode(tmp_path):
    job = DiskJob({'job_id':'id','payload':{}},tmp_path,lambda _:None)
    job.artifact(b'fixture','output','application/octet-stream',kind='audio',filename='voice.flac')
    assert job.artifacts[0]['mime']=='audio/flac'


def test_warm_identical_graphs_rewrite_outputs_without_invalidating_model_loaders():
    from engines.modal_backend.runtime import JobClient
    class Client:
        def submit(self, graph, prompt_id):
            return graph
    graph = {'1': {'class_type': 'UNETLoader', 'inputs': {'unet_name': 'same.safetensors'}},
             '2': {'class_type': 'PreviewImage', 'inputs': {'images': ['1', 0]}}}
    a = JobClient(Client(), 'job-a').submit(graph, 'job-a')
    b = JobClient(Client(), 'job-b').submit(graph, 'job-b')
    assert a['1'] == b['1'] == graph['1']
    assert a['2']['class_type'] == b['2']['class_type'] == 'SaveImage'
    assert a['2']['inputs']['filename_prefix'] != b['2']['inputs']['filename_prefix']
    assert graph['2']['class_type'] == 'PreviewImage'  # caller's graph is not mutated


def test_approval_gap_projection_changes_arrivals_with_render_completion():
    from engines.modal_backend.scenario import project
    r=project({'render_seconds':[150,150,150], 'approval_gaps_seconds':[45,10800],
        'cold_seconds':100,'economy_tail_seconds':20,'interactive_tail_seconds':180,
        'hourly_compute_usd':3.6,'storage_gib':0,'storage_gib_month_usd':0,
        'egress_gib_per_job':0,'egress_gib_usd':0})
    assert r['economy']['allocated_seconds']==810
    assert r['interactive']['allocated_seconds']==1055
    assert r['interactive']['assumed_submission_seconds']==[0,295,11245]


def test_a_vram_cap_starts_comfy_planning_for_and_limited_to_that_card(tmp_path, monkeypatch):
    from engines.modal_backend import runtime as rt
    started = []
    class Child:
        pid = 1
        def poll(self): return None
        def kill(self): pass
        def wait(self, **kwargs): return -9
    def popen(argv, **kwargs):
        started.append((argv, kwargs['env']))
        return Child()
    class Client:
        def __init__(self, *a, **k): pass
        def get_json(self, path): return {}
    monkeypatch.setattr(rt.subprocess, 'Popen', popen)
    monkeypatch.setattr(rt.subprocess, 'check_output', lambda *a, **k: '46068\n')   # an L40S: 45 GiB
    monkeypatch.setitem(sys.modules, 'mq_engine_comfy', type(sys)('mq_engine_comfy'))
    sys.modules['mq_engine_comfy'].ComfyClient = Client
    runtime = rt.Runtime(scratch=tmp_path / 'scratch', models=tmp_path / 'models')
    runtime.start(24)
    argv, env = started[-1]
    assert argv[1:4] == ['-c', rt.LAUNCHER, 'main.py']
    assert argv[argv.index('--reserve-vram') + 1] == '21.388'   # 44.99 - 24 + ComfyUI's usual 0.4
    assert env['MQ_VRAM_CAP_GIB'] == '24' and env['MQ_TORCH_STATS'].endswith('torch-memory.json')
    runtime.start(24)
    assert len(started) == 1          # same cap: the warm ComfyUI stays
    runtime.start(None)
    assert len(started) == 2 and '--reserve-vram' not in started[-1][0] and 'MQ_VRAM_CAP_GIB' not in started[-1][1]
    runtime.process = None
    with pytest.raises(ValueError, match='not below'):
        runtime.start(48)


def test_torch_peaks_come_from_comfys_own_reading_after_this_jobs_reset(tmp_path):
    from engines.modal_backend.runtime import torch_peaks
    stats = tmp_path / 'torch-memory.json'
    stats.write_text(json.dumps({'allocated': 30 * 2**30, 'reserved': 33 * 2**30}))
    assert torch_peaks(stats, wait=0) == {'torch_allocated_bytes': 30 * 2**30, 'torch_reserved_bytes': 33 * 2**30}
    (tmp_path / 'torch-memory.json.reset').touch()   # never applied: the reading may hold an earlier job's peak
    assert torch_peaks(stats, wait=0) == {'torch_memory_error': 'peak reset not applied'}
    (tmp_path / 'torch-memory.json.reset').unlink()
    stats.write_text(json.dumps({'error': 'RuntimeError'}))
    assert torch_peaks(stats, wait=0) == {'torch_memory_error': 'RuntimeError'}
    stats.unlink()
    assert torch_peaks(stats, wait=0) == {'torch_memory_error': 'no reading from ComfyUI'}

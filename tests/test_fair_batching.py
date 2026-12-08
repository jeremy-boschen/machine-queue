"""Coordinator-level tests: no GPU processes or expensive jobs are launched."""
import json

import pytest

from machine_queue.models import EngineRegistration, JobSpec, TaskSpec
from machine_queue.store import Conflict, Store


@pytest.fixture
def rig(tmp_path, monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr('machine_queue.store.time.time', lambda: clock[0])
    store = Store(tmp_path / 'q.sqlite')
    store.add_machine('worker-gpu-host', {'gpu': 1, 'cpu': 4})
    store.heartbeat('worker-gpu-host', {'gpu_blockers': [], 'gpu_contexts': []})
    for engine, tasks in [('visual', ['image', 'video']), ('sound', ['audio'])]:
        store.add_engine(engine, 'worker-gpu-host-gpu')
        store.register_engine(engine, EngineRegistration(version='1', keeps_stack=True, tasks=[
            {'task': f'{t}.test@1', 'description': t, 'input_schema': {'type': 'object'},
             'resources': 'gpu', 'stack': t} for t in tasks]))
    return store, clock


def submit(store, kind, **kw):
    return store.submit(TaskSpec(task=f'{kind}.test@1', name=kind,
                                purpose='Test fair resource scheduling', **kw), 'test')['id']


def tick(rig, seconds):
    store, clock = rig
    # Keep probes/engine liveness fresh across simulated long executions.
    for _ in range(int(seconds)):
        clock[0] += 1
        store.heartbeat('worker-gpu-host', {'gpu_blockers': [], 'gpu_contexts': []})
        store.engine_heartbeat('visual')
        store.engine_heartbeat('sound')


def finish(store, job):
    store.finish_task(job['engine'], job['id'], job['lease'], 'succeeded', {})


def handoff(store, owner):
    request = store.engine_heartbeat(owner)['release']
    assert request
    store.engine_heartbeat(owner, released={'token': request['token'], 'ok': True})
    return request


def test_poll_order_cannot_jump_oldest_ready_job(rig):
    s, _ = rig
    image = submit(s, 'image')
    submit(s, 'audio')
    assert s.claim_task('sound') is None
    assert s.claim_task('visual')['id'] == image


def test_three_images_then_two_videos_then_image_and_forced_empty_pid_handoff(rig):
    s, _ = rig
    ids = [submit(s, kind) for kind in ['image', 'image', 'image', 'video', 'video', 'image']]
    for jid in ids[:3]:
        job = s.claim_task('visual')
        assert job['id'] == jid
        tick(rig, 10)
        finish(s, job)
    assert s.claim_task('visual') is None
    request = handoff(s, 'visual')
    assert request['next_stack'] == 'video'
    for jid in ids[3:5]:
        job = s.claim_task('visual')
        assert job['id'] == jid
        tick(rig, 10)
        finish(s, job)
    assert s.claim_task('visual') is None
    assert handoff(s, 'visual')['next_stack'] == 'image'
    assert s.claim_task('visual')['id'] == ids[5]


def test_actual_time_overrides_equal_job_counts_and_survives_restart(rig):
    s, clock = rig
    first = submit(s, 'image')
    job = s.claim_task('visual')
    tick(rig, 150)
    finish(s, job)
    finish(s, job)  # repeated completion never double-charges
    image = submit(s, 'image')
    audio = submit(s, 'audio')
    with s.tx() as db:
        st = s._fair_state(db, 'worker-gpu-host-gpu')
        assert st['usage']['visual:image'][0] == 150
    s = Store(s.path)
    assert s.claim_task('visual') is None
    assert s.claim_task('sound') is None
    handoff(s, 'visual')
    assert s.claim_task('sound')['id'] == audio


def test_overdue_eligible_waiter_beats_continuous_high_priority_arrivals(rig):
    s, _ = rig
    submit(s, 'image')
    job = s.claim_task('visual')
    audio = submit(s, 'audio')
    tick(rig, 301)
    finish(s, job)
    for _ in range(5):
        jid = submit(s, 'image')
        s.control(jid, 'priority', 'test', priority=100)
    assert s.claim_task('visual') is None
    assert s.claim_task('sound') is None
    handoff(s, 'visual')
    assert s.claim_task('sound')['id'] == audio


def test_holds_dependencies_and_offline_time_do_not_bank_age(rig):
    s, clock = rig
    held = submit(s, 'audio', held=True)
    dependency = submit(s, 'video', held=True)
    dependent = submit(s, 'audio', depends_on=[dependency])
    tick(rig, 301)
    s.control(held, 'resume', 'test')
    image = submit(s, 'image')
    s.control(image, 'priority', 'test', priority=1)
    assert s.claim_task('visual')['id'] == image
    with s.tx() as db:
        ready = s._fair_state(db, 'worker-gpu-host-gpu')['ready']
        assert dependent not in ready
        assert ready[held] == clock[0]
    clock[0] += 400  # no liveness during this gap
    s.engine_heartbeat('sound')
    s.heartbeat('worker-gpu-host', {'gpu_blockers': [], 'gpu_contexts': []})
    with s.tx() as db:
        assert held not in s._fair_state(db, 'worker-gpu-host-gpu')['ready']


def test_lost_reservation_and_fenced_reconcile_account_once(rig):
    s, clock = rig
    submit(s, 'image')
    job = s.claim_task('visual')
    clock[0] += 100
    s.mark_lost()
    s.heartbeat('worker-gpu-host', {'gpu_blockers': [], 'gpu_contexts': []})
    s.engine_heartbeat('sound')
    submit(s, 'audio')
    assert s.claim_task('sound') is None
    s.reconcile(job['id'], 'test', 'Verified all external processes have stopped')
    with pytest.raises(Conflict):
        finish(s, job)
    with s.tx() as db:
        assert s._fair_state(db, 'worker-gpu-host-gpu')['usage']['visual:image'][0] == 100


def test_cpu_jobs_proceed_while_gpu_waits_for_handoff(rig):
    s, _ = rig
    submit(s, 'image')
    job = s.claim_task('visual')
    tick(rig, 1)
    finish(s, job)
    submit(s, 'audio')
    assert s.claim_task('sound') is None
    cpu = s.submit(JobSpec(name='cpu', purpose='Independent CPU scheduling test',
                           pool='worker-gpu-host-cpu', profile='background', argv=['python', '-V']), 'test')
    assert s.claim('worker-gpu-host')['id'] == cpu['id']


def test_stale_release_ack_cannot_complete_replacement_request(rig):
    s, _ = rig
    submit(s, 'image')
    job = s.claim_task('visual')
    finish(s, job)
    audio = submit(s, 'audio')
    assert s.claim_task('sound') is None
    old = s.engine_heartbeat('visual')['release']
    s.control(audio, 'hold', 'test')
    video = submit(s, 'video')
    assert s.claim_task('visual') is None
    request = s.engine_heartbeat('visual')['release']
    assert request['token'] != old['token']
    s.engine_heartbeat('visual', released={'token': old['token'], 'ok': True})
    assert s.engine_heartbeat('visual')['release']['token'] == request['token']
    s.engine_heartbeat('visual', released={'token': request['token'], 'ok': True})
    assert s.claim_task('visual')['id'] == video


def test_stateless_engine_does_not_need_release_hook(rig):
    s, _ = rig
    s.register_engine('sound', EngineRegistration(version='1', tasks=[
        {'task': 'audio.test@1', 'description': 'audio', 'input_schema': {'type': 'object'}, 'resources': 'gpu'}]))
    submit(s, 'audio')
    job = s.claim_task('sound')
    tick(rig, 1)
    finish(s, job)
    image = submit(s, 'image')
    assert s.claim_task('visual')['id'] == image
    assert s.engine_heartbeat('sound')['release'] is None


def test_managed_comfy_busy_report_does_not_reset_eligible_wait(rig):
    s, clock = rig
    submit(s, 'image')
    job = s.claim_task('visual')
    audio = submit(s, 'audio')
    s.claim_task('sound')
    with s.tx() as db:
        since = s._fair_state(db, 'worker-gpu-host-gpu')['ready'][audio]
    for _ in range(20):
        clock[0] += 10
        s.heartbeat('worker-gpu-host', {'gpu_blockers': ['ComfyUI has running or pending work'], 'gpu_contexts': []})
        s.engine_heartbeat('visual')
        s.engine_heartbeat('sound')
    with s.tx() as db:
        assert s._fair_state(db, 'worker-gpu-host-gpu')['ready'][audio] == since

    finish(s, job)
    # Engine heartbeat can precede worker's refreshed idle probe after completion.
    s.engine_heartbeat('sound')
    with s.tx() as db:
        assert s._fair_state(db, 'worker-gpu-host-gpu')['ready'][audio] == since
    s.heartbeat('worker-gpu-host', {'gpu_blockers': [], 'gpu_contexts': []})
    assert s.claim_task('sound') is None
    handoff(s, 'visual')
    assert s.claim_task('sound')['id'] == audio


def test_an_offline_warm_engine_does_not_hold_the_gpu_for_another_stack(rig):
    # An on-demand engine that exits idle while warm must not hold the GPU for another stack.
    # Its GPU processes, if any remain, are still fenced by the probe.
    s, clock = rig
    submit(s, 'image')
    job = s.claim_task('visual')
    tick(rig, 1)
    finish(s, job)
    audio = submit(s, 'audio')
    clock[0] += 60  # visual has exited: no heartbeat since
    s.heartbeat('worker-gpu-host', {'gpu_blockers': [], 'gpu_contexts': []})
    s.engine_heartbeat('sound')
    assert s.claim_task('sound')['id'] == audio


def test_an_offline_engine_still_holding_gpu_processes_blocks_the_gpu(rig):
    s, clock = rig
    s.engine_heartbeat('visual', pids=[4242])
    submit(s, 'image')
    job = s.claim_task('visual')
    finish(s, job)
    audio = submit(s, 'audio')
    clock[0] += 60
    s.heartbeat('worker-gpu-host', {'gpu_blockers': [], 'gpu_contexts': [{'pid': 4242, 'name': 'python.exe'}]})
    s.engine_heartbeat('sound')
    assert s.claim_task('sound') is None
    with s.tx() as db:
        assert 'offline' in db.execute('SELECT waiting FROM jobs WHERE id=?', (audio,)).fetchone()[0]


def test_a_claim_plans_once_however_many_jobs_wait(rig, monkeypatch):
    # A claim must plan once per call regardless of how many v1 jobs are queued.
    s, _ = rig
    image = submit(s, 'image')   # oldest: the plan picks it, so every v1 job below loses the gate
    for i in range(30):
        s.submit(JobSpec(name=f'frame {i}', purpose='Test fair resource scheduling', pool='worker-gpu-host-gpu',
                         argv=['x'], cwd='.'), 'test')
    plans = []
    real = Store._fair_plan
    monkeypatch.setattr(Store, '_fair_plan', lambda self, *a: plans.append(1) or real(self, *a))
    assert s.claim('worker-gpu-host') is None
    assert len(plans) == 1
    assert s.claim_task('visual')['id'] == image
    assert len(plans) == 2

"""Verify the serialized coordinator/engine handoff, including token fencing."""
from fastapi.testclient import TestClient
from machine_queue.models import EngineRegistration, TaskSpec
from machine_queue.server import create_app
from machine_queue.store import Store


def test_release_ack_uses_token_over_http(tmp_path):
    store = Store(tmp_path / 'queue.sqlite')
    store.add_machine('worker-gpu-host', {'gpu': 1, 'cpu': 4})
    store.heartbeat('worker-gpu-host', {'gpu_blockers': [], 'gpu_contexts': []})
    store.add_engine('visual', 'worker-gpu-host-gpu')
    store.register_engine('visual', EngineRegistration(version='1', keeps_stack=True, tasks=[
        {'task': f'{kind}.test@1', 'description': kind, 'input_schema': {'type': 'object'},
         'resources': 'gpu', 'stack': kind} for kind in ('image', 'video')]))
    for kind in ('image', 'video'):
        store.submit(TaskSpec(task=f'{kind}.test@1', name=kind, purpose='Test HTTP stack handoff'), 'test')
    job = store.claim_task('visual')
    store.finish_task('visual', job['id'], job['lease'], 'succeeded', {})
    assert store.claim_task('visual') is None
    headers = {'Authorization': 'Bearer ' + store.token('visual-test', 'engine', 'visual')}
    with TestClient(create_app(store)) as client:
        response = client.post('/api/engine/heartbeat', headers=headers, json={})
        assert response.status_code == 200
        request = response.json()['release']
        assert request['next_stack'] == 'video'
        stale = client.post('/api/engine/heartbeat', headers=headers,
                            json={'released': {'token': 'stale', 'ok': True}})
        assert stale.json()['release']['token'] == request['token']
        assert store.claim_task('visual') is None
        ack = client.post('/api/engine/heartbeat', headers=headers,
                          json={'released': {'token': request['token'], 'ok': True, 'detail': 'stopped'}})
        assert ack.status_code == 200 and ack.json()['release'] is None
        assert store.claim_task('visual')['task'] == 'video.test@1'

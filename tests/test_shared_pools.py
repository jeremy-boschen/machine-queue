"""Fleet visibility is authenticated, read-only, and independent of local state."""
import httpx
from fastapi.testclient import TestClient
from machine_queue.server import create_app
from machine_queue.store import Store


def test_shared_pools_filter_and_auth(tmp_path, monkeypatch):
    from machine_queue import aggregator
    monkeypatch.setattr(aggregator, 'load', lambda data: ({'port': 8790}, 'private-test-token'))
    fleet = {'gateway_host': 'worker-gpu-host', 'hosts': {'worker-gpu-host': {'online': True}, 'worker-mac': {'online': True}, 'spare': {'online': False}},
             'pools': [{'id': 'modal-render', 'host': 'worker-mac', 'machine': None}, {'id': 'worker-gpu-host-gpu', 'host': 'worker-gpu-host', 'machine': 'worker-gpu-host'}],
             'engines': [{'id': 'modal-render', 'pool': 'modal-render', 'host': 'worker-mac'}, {'id': 'comfy', 'pool': 'worker-gpu-host-gpu', 'host': 'worker-gpu-host'}],
             'jobs': [{'name': 'private job'}]}
    calls = []
    def get(url, **kwargs):
        calls.append(url)
        assert url == 'http://127.0.0.1:8790/api/state'
        assert kwargs['headers']['Authorization'] == 'Bearer private-test-token'
        return httpx.Response(200, json=fleet, request=httpx.Request('GET', url))
    monkeypatch.setattr(httpx, 'get', get)
    store = Store(tmp_path / 'queue.sqlite3')
    viewer = store.token('viewer', 'viewer')
    worker = store.token('worker', 'worker', 'worker-gpu-host')
    with TestClient(create_app(store)) as client:
        assert client.get('/api/shared-pools').status_code == 401
        assert client.get('/api/shared-pools', headers={'Authorization': 'Bearer '+worker}).status_code == 403
        assert not calls
        response = client.get('/api/shared-pools', headers={'Authorization': 'Bearer '+viewer})
        assert response.status_code == 200
        assert response.json() == {'host': 'worker-gpu-host', 'pools': [fleet['pools'][0]], 'engines': [fleet['engines'][0]], 'unreachable': ['spare']}
        assert 'private' not in response.text
        assert client.post('/api/shared-pools', headers={'Authorization': 'Bearer '+viewer}).status_code == 403
        def fail(*args, **kwargs):
            raise httpx.ConnectError('secret transport detail')
        monkeypatch.setattr(httpx, 'get', fail)
        response = client.get('/api/shared-pools', headers={'Authorization': 'Bearer '+viewer})
        assert response.status_code == 503
        assert 'secret' not in response.text
        assert client.get('/api/state', headers={'Authorization': 'Bearer '+viewer}).status_code == 200

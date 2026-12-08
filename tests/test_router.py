"""The reverse proxy must preserve the queue's independent authorization boundary."""
import sys

from fastapi.testclient import TestClient
from uvicorn.middleware.proxy_headers import ProxyHeadersMiddleware

from machine_queue import cli
from machine_queue.config import PUBLIC_URL
from machine_queue.server import create_app
from machine_queue.store import Store


def test_router_origin_and_independent_roles(tmp_path):
    store = Store(tmp_path / "queue.sqlite3")
    viewer = store.token("viewer", "viewer")
    operator = store.token("operator", "operator")
    worker = store.token("worker", "worker", "worker-gpu-host")
    app = ProxyHeadersMiddleware(create_app(store), trusted_hosts="127.0.0.1")
    with TestClient(app, base_url=PUBLIC_URL.replace("https:", "http:"),
                    client=("127.0.0.1", 12345)) as client:
        headers = {"X-Forwarded-Proto": "https", "Origin": PUBLIC_URL,
                   "X-Auth-Request-User": "home-user", "Cookie": "_home_login=not-a-queue-token"}
        assert client.get("/", headers=headers).status_code == 200
        assert client.get("/api/state", headers=headers).status_code == 401
        assert client.post("/api/pause", json={"paused": True}, headers=headers).status_code == 401
        headers["Authorization"] = "Bearer " + viewer
        assert client.get("/api/state", headers=headers).status_code == 200
        assert client.post("/api/pause", json={"paused": True}, headers=headers).status_code == 403
        headers["Authorization"] = "Bearer " + worker
        assert client.get("/api/state", headers=headers).status_code == 403
        headers["Authorization"] = "Bearer " + operator
        assert client.post("/api/pause", json={"paused": True}, headers=headers).status_code == 200
        assert client.post("/api/worker/claim", headers=headers).status_code == 403
        headers["Origin"] = "https://other.worker-gpu-host.internal"
        assert client.post("/api/pause", json={"paused": False}, headers=headers).status_code == 403
        assert client.get("/", headers={"Host": "untrusted.internal"}).status_code == 400


def test_untrusted_peer_cannot_supply_https_scheme(tmp_path):
    app = ProxyHeadersMiddleware(create_app(Store(tmp_path / "queue.sqlite3")), trusted_hosts="127.0.0.1")
    with TestClient(app, base_url=PUBLIC_URL.replace("https:", "http:"),
                    client=("192.0.2.1", 12345)) as client:
        assert client.post("/pair", json={"code": "invalid"}, headers={
            "Origin": PUBLIC_URL, "X-Forwarded-Proto": "https"}).status_code == 403


def test_serve_is_loopback_and_trusts_only_local_proxy(monkeypatch):
    import uvicorn
    configs = []

    class Server:
        def __init__(self, config):
            pass

        async def serve(self):
            pass
    monkeypatch.setattr(sys, "argv", ["machine-queue", "serve"])
    monkeypatch.setattr(cli, "config", lambda: {"port": 8787, "router_port": 8789, "machine_port": 8788})
    monkeypatch.setattr("machine_queue.server.create_app", lambda: "app")
    monkeypatch.setattr(uvicorn, "Config", lambda app, **kwargs: configs.append((app, kwargs)) or kwargs)
    monkeypatch.setattr(uvicorn, "Server", Server)
    cli.main()
    assert [(k["host"], k["port"], k["proxy_headers"], k["forwarded_allow_ips"]) for _, k in configs] == [
        ("127.0.0.1", 8787, True, "127.0.0.1"), ("127.0.0.1", 8789, True, "127.0.0.1"), ("127.0.0.1", 8788, True, "127.0.0.1")]
    assert configs[0][0] == "app" and callable(configs[1][0]) and callable(configs[2][0])


def test_pair_uses_router_url(monkeypatch, tmp_path, capsys):
    import qrcode
    class QR:
        def __init__(self, **kwargs):
            pass
        def add_data(self, url):
            assert url.startswith(PUBLIC_URL + "/#pair=")
        def make(self, **kwargs):
            pass
        def make_image(self):
            return self
        def save(self, path):
            pass
        def print_ascii(self, **kwargs):
            pass
    monkeypatch.setattr(cli, "DATA", tmp_path)
    monkeypatch.setattr(qrcode, "QRCode", QR)
    monkeypatch.setattr(sys, "argv", ["machine-queue", "pair", "test-device"])
    cli.main()
    assert PUBLIC_URL in capsys.readouterr().out


def test_machine_listener_names_machines_only_from_its_own_mark(tmp_path):
    from machine_queue.people import machine_link
    machines = tmp_path / "machines.json"
    machines.write_text('{"machine-worker-gpu": "operator"}')
    app = create_app(Store(tmp_path / "queue.sqlite3"), machines_file=machines)
    gpu_host_hdr = {"X-Machine": "CN=machine-worker-gpu,OU=Machine"}
    with TestClient(machine_link(app)) as client:
        assert client.get("/api/state", headers=gpu_host_hdr).status_code == 200
        assert client.get("/api/state", headers={"X-Machine": "CN=machine-spare,OU=Machine"}).status_code == 403
        assert client.get("/api/state", headers={"X-Machine": "CN=Dev"}).status_code == 403
    with TestClient(app) as client:  # the plain API ignores X-Machine: anyone on loopback could send it
        assert client.get("/api/state", headers=gpu_host_hdr).status_code == 401


def test_should_serve_the_router_at_this_machines_lan_address(tmp_path, monkeypatch):
    # Caddy's https://<LAN address>:9100 passes the browser's Host, port included, which its Origin matches.
    monkeypatch.setattr("machine_queue.server.lan_address", lambda: "198.51.100.20")
    store = Store(tmp_path / "queue.sqlite3")
    operator = store.token("operator", "operator")
    app = ProxyHeadersMiddleware(create_app(store), trusted_hosts="127.0.0.1")
    with TestClient(app, base_url="http://198.51.100.20:9100", client=("127.0.0.1", 12345)) as client:
        headers = {"X-Forwarded-Proto": "https", "Origin": "https://198.51.100.20:9100", "Authorization": "Bearer " + operator}
        assert client.post("/api/pause", json={"paused": True}, headers=headers).status_code == 200
        assert client.get("/", headers={"Host": "192.0.2.10:9100"}).status_code == 400

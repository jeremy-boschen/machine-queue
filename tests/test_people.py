"""People through this machine's Caddy: X-User names a person only on the people listener."""
import json
import sys

import pytest
from fastapi.testclient import TestClient

from machine_queue import cli, people
from machine_queue.config import PUBLIC_URL
from machine_queue.server import create_app
from machine_queue.store import Store


@pytest.fixture
def setup(tmp_path):
    store = Store(tmp_path / "queue.sqlite3")
    roles = tmp_path / "people.json"
    roles.write_text(json.dumps({"Dev": "admin", "Alice": "viewer"}))
    return store, roles


def client(store, roles, link):
    app = create_app(store, people_file=roles)
    return TestClient(people.router_link(app) if link else app, base_url=PUBLIC_URL)


def headers(name, **extra):
    return {"X-User": f"CN={name},C=US", "Origin": PUBLIC_URL, **extra}


def test_should_name_a_mapped_person_on_the_router_link(setup):
    store, roles = setup
    with client(store, roles, link=True) as c:
        assert c.get("/api/whoami", headers=headers("Dev")).json() == {"name": "person:Dev", "role": "admin"}
        assert c.get("/api/state", headers=headers("Alice")).status_code == 200


def test_should_hold_a_person_to_their_role(setup):
    store, roles = setup
    with client(store, roles, link=True) as c:
        assert c.post("/api/pause", json={"paused": True}, headers=headers("Alice")).status_code == 403
        assert c.post("/api/pause", json={"paused": True}, headers=headers("Dev")).status_code == 200
        assert c.post("/api/worker/claim", headers=headers("Dev")).status_code == 403


def test_should_refuse_an_unmapped_or_ambiguous_person(setup):
    store, roles = setup
    with client(store, roles, link=True) as c:
        assert c.get("/api/state", headers=headers("Bob")).status_code == 403
        for value in ("CN=Dev,CN=Alice", "CN=Dev+CN=Alice", "C=US", "CN="):
            assert c.get("/api/state", headers={"X-User": value}).status_code == 403


def test_should_never_read_x_user_on_the_plain_listener(setup):
    store, roles = setup
    with client(store, roles, link=False) as c:
        assert c.get("/api/state", headers=headers("Dev")).status_code == 401
        assert c.get("/api/whoami", headers=headers("Dev")).status_code == 401
        # A forged scope key cannot come from a header either.
        assert c.get("/api/state", headers=headers("Dev", **{"Router-Link": "1"})).status_code == 401


def test_should_keep_bearer_tokens_for_programs(setup):
    store, roles = setup
    operator = store.token("example-app-ui", "operator")
    for link in (False, True):
        with client(store, roles, link=link) as c:
            assert c.get("/api/whoami", headers={"Authorization": "Bearer " + operator}).json() == \
                {"name": "example-app-ui", "role": "operator"}


def test_should_refuse_a_malformed_role_file(setup, tmp_path):
    (tmp_path / "people.json").write_text(json.dumps({"Dev": "owner"}))
    with pytest.raises(ValueError):
        people.load(tmp_path / "people.json")


def test_should_serve_the_people_listener_beside_the_api(monkeypatch):
    import uvicorn
    configs = []

    class Server:
        def __init__(self, config):
            configs.append(config)

        async def serve(self):
            return None

    monkeypatch.setattr(sys, "argv", ["machine-queue", "serve"])
    monkeypatch.setattr(cli, "config", lambda: {"port": 8787, "router_port": 8789})
    monkeypatch.setattr("machine_queue.server.create_app", lambda: "app")
    monkeypatch.setattr(uvicorn, "Server", Server)
    cli.main()
    api, people_listener = configs
    assert (api.host, api.port, people_listener.host, people_listener.port) == ("127.0.0.1", 8787, "127.0.0.1", 8789)
    assert people_listener.ssl_certfile is None and people_listener.lifespan == "off"

"""Discovery: what an announcement may claim, and how peers are kept. No network needed."""
from types import SimpleNamespace

from zeroconf import ServiceStateChange

from machine_queue import discovery
from machine_queue.discovery import SERVICE, Discovery, parse, txt

NAME = f"worker-gpu-host.{SERVICE}"


def props(**overrides):
    return {k.encode(): v.encode() for k, v in {**txt("worker-gpu-host", ["worker-gpu", "worker-cpu"], "abc123"), **overrides}.items()}


def test_txt_record_should_stay_small():
    assert sum(len(k) + len(v) + 2 for k, v in txt("homeserver", ["homeserver-gpu", "homeserver-cpu"], "abc123").items()) < 200


def test_parse_should_build_url_from_id_not_the_record():
    peer = parse(NAME, {**props(), b"url": b"https://evil.example"}, ["192.0.2.20"])
    assert peer == {"id": "worker-gpu-host", "url": "https://mq.worker-gpu-host.internal", "pools": ["worker-gpu", "worker-cpu"],
                    "boot": "abc123", "addresses": ["192.0.2.20"]}


def test_parse_should_skip_records_it_does_not_understand():
    assert parse(NAME, props(api="3")) is None
    assert parse(NAME, props(txtvers="2")) is None
    assert parse(NAME, props(id="worker-mac")) is None  # id must equal the instance name
    assert parse(f"Bad Name.{SERVICE}", props(id="Bad Name")) is None


class FakeZeroconf:
    def __init__(self, records):
        self.records = records

    def get_service_info(self, service_type, name, timeout):
        rec = self.records.get(name)
        return rec and SimpleNamespace(properties=rec, parsed_addresses=lambda: ["192.0.2.20"])

    def close(self):
        pass


def test_should_track_peers_and_ignore_itself(monkeypatch):
    monkeypatch.setattr(discovery, "ServiceBrowser", lambda *a, **k: SimpleNamespace(cancel=lambda: None))
    events = []
    zc = FakeZeroconf({NAME: props(), f"worker-mac.{SERVICE}": {k.encode(): v.encode() for k, v in txt("worker-mac", [], "x").items()}})
    d = Discovery(on_change=lambda e, p: events.append((e, p["id"])), zc=zc)
    d.host = "worker-mac"
    d._changed(zc, SERVICE, f"worker-mac.{SERVICE}", ServiceStateChange.Added)
    d._changed(zc, SERVICE, NAME, ServiceStateChange.Added)
    d._changed(zc, SERVICE, NAME, ServiceStateChange.Updated)
    assert list(d.snapshot()) == ["worker-gpu-host"]
    d._changed(zc, SERVICE, NAME, ServiceStateChange.Removed)
    assert d.snapshot() == {} and events == [("added", "worker-gpu-host"), ("updated", "worker-gpu-host"), ("removed", "worker-gpu-host")]


def test_announcement_should_retry_a_held_name_without_stopping_the_queue():
    import time
    from zeroconf import NonUniqueNameException
    from machine_queue.discovery import Announcement
    attempts = []

    class Made:
        closed = False

        def close(self):
            Made.closed = True

    def make():
        attempts.append(time.monotonic())
        if len(attempts) < 3:
            raise NonUniqueNameException
        return Made()
    announcement = Announcement("worker-mac", ["mac-gpu"], retry_seconds=0.05, make=make)
    deadline = time.monotonic() + 5
    while announcement.discovery is None and time.monotonic() < deadline:
        time.sleep(0.02)
    assert len(attempts) == 3 and announcement.discovery is not None
    announcement.close()
    assert Made.closed

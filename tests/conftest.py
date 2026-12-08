import pytest


@pytest.fixture(autouse=True)
def no_live_config(tmp_path_factory, monkeypatch):
    """Tests never read this machine's data/config.json: its host would change the expected addresses."""
    monkeypatch.setattr("machine_queue.config.DATA", tmp_path_factory.mktemp("data"))

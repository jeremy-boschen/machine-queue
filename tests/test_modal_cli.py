from pathlib import Path
import sys
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from machine_queue import cli


def test_paid_pool_budget_flag_reaches_existing_store(monkeypatch, tmp_path):
    calls = []
    class Store:
        def __init__(self, path):
            assert path == tmp_path / 'queue.sqlite3'
        def add_pool(self, name, limits, machine):
            calls.append((name, limits, machine))
    monkeypatch.setattr(cli, 'DATA', tmp_path)
    monkeypatch.setattr(cli, 'Store', Store)
    monkeypatch.setattr(sys, 'argv', ['mq', 'add-pool', 'modal-render', '--concurrent', '1', '--budget', '800'])
    cli.main()
    assert calls == [('modal-render', {'concurrent': 1, 'budget': 800}, None)]

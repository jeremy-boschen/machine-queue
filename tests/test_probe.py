from types import SimpleNamespace

from machine_queue import worker


def fake_probe(monkeypatch, apps, names):
    outputs = {"--query-gpu=name,memory.total,memory.used,utilization.gpu": "NVIDIA GeForce RTX 4070, 12282, 153, 0",
               "--query-compute-apps=pid,process_name": apps}
    monkeypatch.setattr(worker.subprocess, "run", lambda argv, **kw: SimpleNamespace(stdout=outputs[argv[1]]))
    monkeypatch.setattr(worker.psutil, "Process", lambda pid: SimpleNamespace(name=lambda: names[pid]))
    monkeypatch.setattr(worker.psutil, "process_iter", lambda attrs: [])


def test_ignored_gpu_processes_do_not_block(monkeypatch):
    fake_probe(monkeypatch, "1, a\n2, b\n3, c\n4, d",
               {1: "dwm.exe", 2: "EpicGamesLauncher.exe", 3: "EOSOverlayRenderer-Win64-Shipping.exe", 4: "blender.exe"})
    report = worker.probe({"nvidia_probe": True, "gpu_ignore_processes": ["epicgameslauncher.exe", "EOSOverlayRenderer-Win64-Shipping.exe"]})
    assert report["gpu_blockers"] == []
    assert report["gpu_contexts"] == [{"pid": 4, "name": "blender.exe"}]
    assert report["observations"]["gpu_ignored"] == ["dwm.exe (PID 1)", "epicgameslauncher.exe (PID 2)",
                                                     "eosoverlayrenderer-win64-shipping.exe (PID 3)"]


def test_unlisted_gpu_process_still_blocks(monkeypatch):
    fake_probe(monkeypatch, "2, b", {2: "EpicGamesLauncher.exe"})
    report = worker.probe({"nvidia_probe": True})
    assert report["gpu_contexts"] == [{"pid": 2, "name": "epicgameslauncher.exe"}]

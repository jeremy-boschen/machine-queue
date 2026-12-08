"""Shared cloud pool controller: comfy.workflow@1 (registered pipelines) and program.run@1 (reviewed program
releases in one-off sandboxes, engines/modal_backend/programs.py). One ledger, one lock, one job at a time."""
import argparse
import faulthandler
import json
import signal
import sys
import threading
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / 'sdk')]
from mq_engine import Engine, TaskType
from engines.modal_backend.controller import Controller
from engines.modal_backend.billing import refresh as refresh_billing
from engines.modal_backend.programs import CloudPrograms
from machine_queue.locking import single_instance


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--config', required=True)
    p.add_argument('--state-dir', type=Path, required=True)
    p.add_argument('--gpu', default='L40S', help='the deployed default card; a job may name any Modal GPU')
    p.add_argument('--catalog', type=Path, default=ROOT / 'engines/modal_backend/pipelines.json')
    a = p.parse_args()
    with single_instance(a.state_dir / 'controller.lock'):
        run(a)


def run(a):
    catalog = json.loads(a.catalog.read_text())
    if catalog['gpu'] != a.gpu:
        raise ValueError('catalog GPU differs from controller profile')
    controller = Controller(a.state_dir, catalog)
    task = TaskType('comfy.workflow@1', 'Private bounded Modal ComfyUI rendering', None,
        controller.run, resources='remote', stack='modal-comfy',
        offer={'implementation': 'mq-modal-comfy', 'revision': 1,
               'ext': {'mq-modal-comfy': 1},
               'inputs': [f'input{i}' for i in range(1, 9)],
               'facts': {'provider': 'modal', 'device': 'cuda', 'accelerator': a.gpu,
                         'vram_gib': {'L40S': 48, 'H100': 80}.get(a.gpu, 48), 'arch': 'x86_64', 'os': 'linux'}})
    cloud = CloudPrograms(a.state_dir, controller.adapter.ledger)
    def run_program(job):
        with controller.lock:  # never alongside a ComfyUI render or its model preparation
            controller.active = job.id
            try:
                return cloud.run(job)
            finally:
                controller.active = None
    def recover(job):
        return run_program(job) if job.task == 'program.run@1' else controller.recover(job)
    program = TaskType('program.run@1', 'Run a reviewed program release in a one-off GPU sandbox (paid)', None,
        run_program, resources='remote', stack='modal-program', offer=cloud.offer)
    engine = Engine([task, program], version='0.3', config=a.config, concurrency=1,
                    state_dir=a.state_dir / 'engine', recover=recover,
                    capabilities=lambda: {'cloud_pipelines': list(catalog['pipelines']), 'cloud_programs': cloud.capabilities()},
                    remote_batching={'implementation': 'mq-modal-comfy', 'default_pipeline': catalog['default_pipeline'],
                                     'max_jobs': 3, 'max_seconds': 120, 'max_wait_seconds': 300})
    faulthandler.register(signal.SIGUSR1, all_threads=True)   # kill -USR1 <pid>: every thread's stack into the log
    signal.signal(signal.SIGTERM, lambda *_: engine.shutdown())
    signal.signal(signal.SIGINT, lambda *_: engine.shutdown())
    def billing():
        try:
            refresh_billing(a.state_dir, ROOT / 'data')
        except Exception as exc:
            print(f'billing refresh: {type(exc).__name__}: {exc}', flush=True)

    def maintain():
        billing()
        ticks = 0
        while not engine.stop.wait(60):
            ticks += 1
            if ticks % 10 == 0:
                billing()
            controller.maintenance()
            if controller.lock.acquire(blocking=False):
                try:
                    cloud.cleanup_retrieved()
                except Exception as exc:
                    print(f'program cleanup: {type(exc).__name__}', flush=True)
                finally:
                    controller.lock.release()
    housekeeping = threading.Thread(target=maintain, name='cloud-retention', daemon=True)
    housekeeping.start()
    print('Shared Modal controller ready; explicit paid-pool submissions only', flush=True)
    try:
        engine.run()
    finally:
        engine.shutdown()
        housekeeping.join(timeout=10)


if __name__ == '__main__':
    main()

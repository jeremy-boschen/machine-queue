"""One home controller for the shared cloud pool, hosted by its owning queue.

No second job queue: the engine receives a leased Machine Queue job. This layer
owns dependency preparation, provider state and verified-output retention.
"""
import json
import threading
import time
from pathlib import Path

from mq_engine import Cancelled, Uncertain, TaskFailed
from .adapter import Adapter, digest_payload
from .core import atomic_json, digest
from .runtime import required_models, validate_workflow


class Controller:
    def __init__(self, state_dir, catalog, adapter=None, assets=None):
        from .assets import Assets, validate_catalog
        self.root = Path(state_dir)
        self.root.mkdir(parents=True, exist_ok=True)
        self.catalog = validate_catalog(catalog)
        runtime = digest(Path(__file__).with_name('runtime.py'))
        if any(p['runtime_sha256'] != runtime for p in self.catalog['pipelines'].values()):
            raise ValueError('catalog runtime differs from installed audited runtime')
        self.adapter = adapter or Adapter(self.root, gpu=self.catalog['gpu'])
        self.assets = assets or Assets(self.root, self.adapter.ledger)
        self.lock = threading.RLock()
        self.states = {}
        self.active = None
        self.error = None
        self.save()

    def save(self):
        atomic_json(self.root / 'controller-status.json', {
            'updated': time.time(), 'owner': 'worker-mac', 'pool': 'modal-render',
            'active_job': self.active, 'pipelines': self.states, 'last_maintenance_error': self.error,
            'budget': self.adapter.ledger.summary(),
            'retention': {'verified_outputs_grace_seconds': 3600, 'automatic_cleanup': True},
        })

    def select(self, job):
        ext = job.spec.get('ext', {}).get('mq-modal-comfy', {})
        params = ext.get('params', {})
        if set(params) - {'pipeline', 'gpu', 'vram_cap_gib'}:
            raise TaskFailed('unknown cloud pipeline parameter')
        cap = params.get('vram_cap_gib')
        if cap is not None and (isinstance(cap, bool) or not isinstance(cap, (int, float)) or not 4 <= cap <= 192):
            raise TaskFailed('vram_cap_gib is a number of GiB from 4 to 192')
        from .adapter import GPUS
        if 'gpu' in params and params['gpu'] not in GPUS:
            raise TaskFailed(f'unknown Modal GPU {params["gpu"]!r}; one of {", ".join(GPUS)}')
        name = params.get('pipeline', self.catalog['default_pipeline'])
        if not isinstance(name, str) or name not in self.catalog['pipelines']:
            raise TaskFailed('pipeline is not registered in this cloud pool')
        pipeline = self.catalog['pipelines'][name]
        validate_workflow(job.payload['graph'])
        nodes = {n['class_type'] for n in job.payload['graph'].values()}
        if nodes - set(pipeline['nodes']):
            raise TaskFailed('workflow uses nodes outside its registered pipeline')
        models = {entry['path'] for entry in pipeline['models']['files']}
        if required_models(job.payload['graph']) - models:
            raise TaskFailed('workflow requests models outside its registered pipeline')
        return name, pipeline

    def prepare(self, name, pipeline, progress=lambda _: None, check=lambda: None):
        identity = digest_payload(pipeline)
        self.states[name] = {'phase': 'preparing', 'identity': identity}
        self.save()
        progress('Preparing cloud pipeline: ' + name)
        try:
            self.assets.prepare(name, pipeline['models'], check=check, progress=progress)
        except BaseException:
            self.states[name]['phase'] = 'blocked'
            self.save()
            raise
        self.states[name] = {'phase': 'ready', 'identity': identity}
        self.save()

    def run(self, job):
        with self.lock:
            name, pipeline = self.select(job)
            self.active = job.id
            try:
                # Recovery never prepares/deploys anything or repeats a GPU call.
                if (self.root / (job.id + '.json')).exists():
                    return self.adapter.recover(job)
                job.check()
                self.prepare(name, pipeline, lambda msg: job.progress(msg, force=True), job.check)
                job.check()
                self.states[name]['phase'] = 'running'
                self.save()
                job.cloud_pipeline = {'name': name, 'identity': digest_payload(pipeline),
                                      'runtime_sha256': pipeline['runtime_sha256']}
                params = job.spec.get('ext', {}).get('mq-modal-comfy', {}).get('params', {})
                job.cloud_gpu = params.get('gpu')
                job.cloud_vram_cap_gib = params.get('vram_cap_gib')
                result = self.adapter.run(job)
                result['cloud_pipeline'] = {'name': name, 'identity': digest_payload(pipeline)}
                return result
            except Uncertain:
                self.states[name] = {'phase': 'uncertain', 'job_id': job.id}
                raise
            finally:
                if self.states.get(name, {}).get('phase') == 'running':
                    self.states[name]['phase'] = 'idle'
                self.active = None
                self.save()

    def recover(self, job):
        return self.run(job)

    def maintenance(self):
        # Do not race preparation, output import or a running GPU job.
        if not self.lock.acquire(blocking=False):
            return
        try:
            self.assets.cleanup_retrieved()
            self.error = None
        except Exception as exc:
            self.error = type(exc).__name__  # no private provider exceptions in status
        finally:
            self.save()
            self.lock.release()

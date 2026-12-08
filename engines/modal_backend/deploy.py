"""One private GPU function per project; prompts and graphs are runtime inputs."""
import json
import os
import time
from pathlib import Path

import modal

APP = 'mq-private-render'
ENVIRONMENT = 'mq-private-render'
GPU = os.environ.get('MQ_MODAL_GPU', 'L40S')   # the default card; a job may name another (adapter.GPUS, with_options)
GPUS = {'T4': 'T4', 'L4': 'L4', 'A10G': 'A10G', 'L40S': 'L40S', 'A100-40GB': 'A100', 'A100-80GB': 'A100',
        'RTX-PRO-6000': 'RTX PRO 6000', 'H100': 'H100', 'H200': 'H200', 'B200': 'B200', 'B300': 'B300'}
if GPU not in GPUS:
    raise ValueError(f'unknown Modal GPU {GPU!r}')
ROOT = Path(__file__).resolve().parents[2]
LOCK = json.loads((Path(__file__).with_name('stack.json')).read_text())
from .core import digest
if modal.is_local() and digest(ROOT / LOCK['source_archive']) != LOCK['source_archive_sha256']:
    raise ValueError('ComfyUI source archive differs from the pinned local revision')
if modal.is_local():
    for helper in LOCK.get('source_helpers', []):
        if digest(ROOT/helper['path']) != helper['sha256']:
            raise ValueError('Comfy source helper differs from pinned revision')
app = modal.App(APP)
models = modal.Volume.from_name(APP + '-models', create_if_missing=True)
jobs = modal.Volume.from_name(APP + '-jobs', create_if_missing=True)
state = modal.Dict.from_name(APP + '-state', create_if_missing=True)
image = (modal.Image.from_registry(LOCK['base_image'])
         .run_commands("timeout 180 sh -c 'apt-get update && apt-get install -y --no-install-recommends git ffmpeg libgl1 libglib2.0-0 && rm -rf /var/lib/apt/lists/*'")
         .add_local_file(ROOT / LOCK['source_archive'], '/opt/comfy-source.tar', copy=True)
         .run_commands('mkdir -p /opt/comfy && tar -xf /opt/comfy-source.tar -C /opt/comfy && rm /opt/comfy-source.tar')
         .add_local_file(Path(__file__).with_name('worker-lock.txt'), '/opt/worker-lock.txt', copy=True)
         .run_commands('timeout 600 python -m pip install --no-cache-dir --extra-index-url https://download.pytorch.org/whl/cu130 -r /opt/worker-lock.txt')
         .run_commands("timeout 180 sh -c 'apt-get update && apt-get install -y --no-install-recommends build-essential && rm -rf /var/lib/apt/lists/*'")
         .env({'PYTHONPATH': '/app:/app/sdk', 'HF_HUB_OFFLINE': '1', 'HF_HUB_DISABLE_TELEMETRY': '1',
               'DO_NOT_TRACK': '1', 'TMPDIR': '/scratch', 'TORCHINDUCTOR_CACHE_DIR': '/scratch/compile'})
         .add_local_file(ROOT / LOCK['source_helpers'][0]['path'], LOCK['source_helpers'][0]['container_path'])
         .add_local_dir(ROOT / 'sdk/mq_engine', '/app/sdk/mq_engine')
         .add_local_dir(ROOT / 'sdk/mq_engine_comfy', '/app/sdk/mq_engine_comfy')
         .add_local_file(ROOT / 'engines/comfy_engine.py', '/app/engines/comfy_engine.py')
         .add_local_file(Path(__file__).with_name('core.py'), '/app/engines/modal_backend/core.py')
         .add_local_file(Path(__file__).with_name('runtime.py'), '/app/engines/modal_backend/runtime.py'))
_runtime = None


@app.function(image=image, gpu=GPU, cpu=(2, 4), memory=(16384, 32768),
              volumes={'/models': models, '/jobs': jobs}, timeout=900, startup_timeout=240,
              min_containers=0, buffer_containers=0, max_containers=1, scaledown_window=20,
              retries=0, enable_memory_snapshot=False, block_network=True)
def render(job_id: str):
    """Bounded render; return a small manifest, never video bytes."""
    import uuid
    from engines.modal_backend.core import atomic_json
    from engines.modal_backend.runtime import Runtime
    if str(uuid.UUID(job_id)) != job_id:
        raise ValueError('job id must be a canonical UUID')
    jobs.reload()
    root = Path('/jobs') / job_id
    complete = root / 'complete.json'
    if complete.exists():
        return json.loads(complete.read_text())
    marker = root / 'started.json'
    if marker.exists():
        raise RuntimeError('previous execution is unresolved; reconcile, never auto-retry')
    request = json.loads((root / 'request.json').read_text())
    if request.get('job_id') != job_id:
        raise ValueError('request identity mismatch')
    if request.get('pipeline'):
        from engines.modal_backend import runtime as runtime_module
        if digest(runtime_module.__file__) != request['pipeline']['runtime_sha256']:
            raise ValueError('deployed runtime differs from the admitted pipeline')
    import subprocess
    device = subprocess.check_output(['nvidia-smi', '--query-gpu=name', '--format=csv,noheader'], text=True).strip()
    import re
    expected = request.get('expected_gpu')
    if expected not in GPUS or not re.search(r'\b' + re.escape(GPUS[expected]) + r'\b', device):
        raise ValueError(f'container GPU {device!r} is not the admitted {expected!r}; no fallback')
    actual_gpu = expected
    started = time.time()
    atomic_json(marker, {'started_utc_epoch': started})
    jobs.commit()
    worker_id = os.environ.get('MODAL_TASK_ID', 'unavailable')
    global _runtime
    cold = _runtime is None or _runtime.process is None
    if _runtime is None:
        _runtime = Runtime()
    def progress(value):
        state[job_id] = {**value, 'worker_id': worker_id, 'updated': time.time()}
    progress({'phase': 'initializing'})
    try:
        # Resident Comfy models retain mmap handles. Reloading a Modal Volume
        # with open files fails; immutable model contents only need a cold reload.
        if cold:
            models.reload()
        result = _runtime.run(request, root, progress)
        result.update(job_id=job_id, worker_id=worker_id, cold=cold, gpu=actual_gpu, device_name=device,
                      remote_started=started, remote_finished=time.time(), stack=LOCK)
        atomic_json(complete, result)
        jobs.commit()  # visibility/durability before return
        progress({'phase': 'succeeded'})
        return result
    except BaseException as exc:
        import traceback
        (root / 'private-exception.log').write_text(traceback.format_exc())
        progress({'phase': 'failed'})
        # Persist only redacted failure state. No prompt, workflow or raw node exception in logs.
        atomic_json(root / 'failure.json', {'status': 'failed', 'at': time.time(), 'exception_type': type(exc).__name__})
        # Diagnostics stay in authenticated job storage, never operational stdout.
        log = Path('/scratch/comfy.log')
        if log.exists():
            (root / 'private-runtime.log').write_bytes(log.read_bytes()[-65536:])
        jobs.commit()
        raise RuntimeError('render failed; inspect the project job manifest') from None


@app.function(image=modal.Image.debian_slim(python_version='3.12'),
              timeout=330, cpu=0.125, memory=128, max_containers=1,
              min_containers=0, buffer_containers=0, scaledown_window=2, retries=0)
def expire_interactive(deadline: float):
    """Bounded CPU-only watchdog, spawned only when interactive mode is requested."""
    if not time.time() < deadline <= time.time() + 301:
        raise ValueError('expiry must be within five minutes')
    time.sleep(max(0, deadline - time.time()))
    if state.get('interactive_until', 0) == deadline:
        f = modal.Function.from_name(APP, 'render', environment_name=ENVIRONMENT)
        f.update_autoscaler(min_containers=0, buffer_containers=0, max_containers=1, scaledown_window=20)
        state['interactive_until'] = 0


@app.function(image=modal.Image.debian_slim(python_version='3.12'),
              timeout=1260, cpu=0.125, memory=128, max_containers=1,
              min_containers=0, buffer_containers=0, scaledown_window=2, retries=0)
def watch_job(job_id: str, deadline: float):
    """CPU-only deadline also bounds repeated GPU container initialization failures."""
    if not time.time() < deadline <= time.time() + 1201:
        raise ValueError('invalid watchdog deadline')
    state['watch:' + job_id] = {'armed': True, 'deadline': deadline}
    while time.time() < deadline:
        if state.get(job_id, {}).get('phase') in ('succeeded', 'failed', 'cancelled'):
            return
        time.sleep(min(5, max(0, deadline-time.time())))
    call_id = state.get('call:' + job_id)
    if call_id:
        modal.FunctionCall.from_id(call_id).cancel(terminate_containers=True)
    # Init failures can remain PENDING despite call cancellation. Stop only this
    # namespaced single-worker app. Its next invocation needs an explicit release.
    import asyncio
    from modal.client import _Client
    from modal_proto import api_pb2
    async def stop_project():
        client = await _Client.from_env()
        await client.stub.AppStop(api_pb2.AppStopRequest(app_id=app.app_id))
    state['watch:' + job_id] = {'expired': True, 'deadline': deadline}
    asyncio.run(stop_project())

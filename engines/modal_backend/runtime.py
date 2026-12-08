"""ComfyUI runtime, independent of Modal. No home credentials or public listener."""
import json
import mimetypes
import os
import shutil
import subprocess
import sys
import time
import threading
from pathlib import Path

from engines.modal_backend.core import atomic_json, digest, relative_path, verify

# Starts ComfyUI's main.py in this interpreter with a thread that reads torch's own peak memory
# (nvidia-smi only shows what the caching allocator holds) and, given a cap, limits torch to it.
# The thread touches torch only after ComfyUI has initialised CUDA: importing torch first would
# skip ComfyUI's cudaMallocAsync setup.
LAUNCHER = r'''
import json, os, runpy, sys, threading, time
def watch():
    while True:
        try:
            if sys.modules['torch'].cuda.is_initialized():
                break
        except (KeyError, AttributeError):
            pass
        time.sleep(0.02)
    torch, stats = sys.modules['torch'], os.environ['MQ_TORCH_STATS']
    cap = os.environ.get('MQ_VRAM_CAP_GIB')
    if cap:
        torch.cuda.set_per_process_memory_fraction(
            min(1.0, float(cap) * 2**30 / torch.cuda.get_device_properties(0).total_memory))
    while True:
        try:
            if os.path.exists(stats + '.reset'):
                torch.cuda.reset_peak_memory_stats()
                os.remove(stats + '.reset')
            value = {'allocated': torch.cuda.max_memory_allocated(), 'reserved': torch.cuda.max_memory_reserved()}
        except Exception as exc:
            value = {'error': type(exc).__name__}
        with open(stats + '.part', 'w') as f:
            json.dump(value, f)
        os.replace(stats + '.part', stats)
        time.sleep(0.25)
threading.Thread(target=watch, daemon=True).start()
sys.argv = sys.argv[1:]
runpy.run_path(sys.argv[0], run_name='__main__')
'''


class Runtime:
    def __init__(self, root='/opt/comfy', models='/models', scratch='/scratch'):
        self.root, self.models, self.scratch = Path(root), Path(models), Path(scratch)
        self.process = None
        self.boot_seconds = None
        self.vram_cap_gib = None
        self.verified_models = set()

    def stop(self):
        # Our private child only, never a machine's managed ComfyUI.
        if self.process is not None and self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=10)
        self.process = None

    def start(self, vram_cap_gib=None):
        from mq_engine_comfy import ComfyClient
        if self.process is not None:
            if self.process.poll() is not None:
                raise RuntimeError('ComfyUI exited; do not silently retry a render')
            if vram_cap_gib == self.vram_cap_gib:
                return self.client
            self.stop()  # a different cap needs a ComfyUI started with it
        started = time.monotonic()
        self.scratch.mkdir(parents=True, exist_ok=True)
        paths = {'modal': {'base_path': str(self.models), **{k: k for k in
                 ('diffusion_models', 'text_encoders', 'vae', 'adapters', 'checkpoints')}}}
        # JSON is also valid YAML.
        atomic_json(self.scratch / 'model-paths.json', paths)
        env, memory = dict(os.environ, MQ_TORCH_STATS=str(self.scratch / 'torch-memory.json')), []
        if vram_cap_gib is not None:
            total = int(subprocess.check_output(['nvidia-smi', '--query-gpu=memory.total', '--format=csv,noheader,nounits'],
                                                text=True).split()[0]) / 1024
            if vram_cap_gib >= total:
                raise ValueError(f'vram_cap_gib {vram_cap_gib} is not below this card\'s {total:.1f} GiB')
            # ComfyUI plans offloading as on a card of the cap's size (keeping its usual 0.4 GiB on Linux);
            # torch's own limit makes going over it fail instead of quietly using the rest of the card.
            env['MQ_VRAM_CAP_GIB'] = str(vram_cap_gib)
            memory = ['--reserve-vram', f'{total - vram_cap_gib + 0.4:.3f}']
        self.log = (self.scratch / 'comfy.log').open('wb')  # private, never stream prompts
        self.process = subprocess.Popen([sys.executable, '-c', LAUNCHER, 'main.py', '--listen', '127.0.0.1',
            '--port', '8188', '--disable-auto-launch', '--disable-all-custom-nodes',
            '--extra-model-paths-config', str(self.scratch / 'model-paths.json'),
            '--input-directory', str(self.scratch / 'input'), '--output-directory', str(self.scratch / 'output'),
            '--temp-directory', str(self.scratch / 'temp'), *memory], cwd=self.root, env=env,
            stdout=self.log, stderr=subprocess.STDOUT)
        self.vram_cap_gib = vram_cap_gib
        self.client = ComfyClient('http://127.0.0.1:8188', input_dir=str(self.scratch / 'input'))
        while time.monotonic() - started < 180:
            if self.process.poll() is not None:
                raise RuntimeError('ComfyUI initialization failed (private runtime log)')
            try:
                self.client.get_json('/system_stats')
                self.boot_seconds = time.monotonic() - started
                return self.client
            except OSError:
                time.sleep(1)
        self.process.kill()
        self.process.wait()
        raise TimeoutError('ComfyUI startup exceeded 180 seconds')

    def run(self, request, job_dir, progress):
        from engines.comfy_engine import Workflows
        validate_workflow(request['payload']['graph'])
        verify_started = time.monotonic()
        wanted = required_models(request['payload']['graph'])
        progress({'phase': 'verifying staged models' if wanted else 'starting ComfyUI'})
        if wanted:
            manifest = json.loads((self.models / 'manifest.json').read_text())
            entries = {x['path']: x for x in manifest['files']}
            for name in wanted:
                if name not in entries:
                    raise ValueError('requested model is not in the staged manifest')
                key = (name, entries[name]['sha256'])
                if key not in self.verified_models:
                    verify(self.models / relative_path(name), entries[name])
                    self.verified_models.add(key)
        hash_seconds = time.monotonic() - verify_started
        cap = request.get('vram_cap_gib')
        if self.process is not None and cap != self.vram_cap_gib:
            self.stop()
        cold = self.process is None
        client = self.start(cap)
        stats = self.scratch / 'torch-memory.json'
        self.scratch.mkdir(parents=True, exist_ok=True)
        stats.with_name(stats.name + '.reset').touch()   # this job's peaks only
        job = DiskJob(request, job_dir, progress)
        metrics = {'peak_child_rss_bytes': None, 'peak_device_used_mib': None,
                   'torch_allocated_bytes': None, 'torch_reserved_bytes': None}
        process_pid = self.process.pid
        stopped = threading.Event()
        def sample():
            import psutil
            while not stopped.is_set():
                try:
                    process = psutil.Process(process_pid)
                    rss = sum(p.memory_info().rss for p in [process, *process.children(recursive=True)])
                    metrics['peak_child_rss_bytes'] = max(metrics['peak_child_rss_bytes'] or 0, rss)
                    smi = subprocess.run(['nvidia-smi', '--query-gpu=memory.used', '--format=csv,noheader,nounits'],
                                         capture_output=True, text=True, timeout=3)
                    if smi.returncode == 0:
                        metrics['peak_device_used_mib'] = max(metrics['peak_device_used_mib'] or 0,
                                                             int(smi.stdout.strip().splitlines()[0]))
                except (OSError, ValueError, subprocess.TimeoutExpired, psutil.Error):
                    pass
                stopped.wait(1)
        sampler = threading.Thread(target=sample, daemon=True)
        sampler.start()
        try:
            recipe = Workflows(JobClient(client, job.id), None)._run(job)
        except BaseException:
            # A lost Comfy connection must not leave an orphan inference running
            # after this invocation reports failure. This is our private child only.
            self.stop()
            raise
        finally:
            stopped.set()
            sampler.join(timeout=5)
        metrics.update(torch_peaks(stats))
        for d in ('output', 'temp'):
            shutil.rmtree(self.scratch / d, ignore_errors=True)
        return {'artifacts': job.artifacts, 'recipe': recipe, 'model_verification_seconds': hash_seconds,
                'comfy_init_seconds': self.boot_seconds if cold else 0, 'memory': metrics,
                'memory_sampling_interval_seconds': 1, 'vram_cap_gib': cap}


def torch_peaks(stats, wait=5):
    """torch's peak allocated/reserved bytes for this job, from the launcher's thread inside ComfyUI."""
    reset = stats.with_name(stats.name + '.reset')
    deadline = time.monotonic() + wait
    while reset.exists() and time.monotonic() < deadline:
        time.sleep(0.1)
    time.sleep(0.5)  # one more write after the last step
    try:
        value = json.loads(stats.read_text())
    except (OSError, ValueError):
        return {'torch_memory_error': 'no reading from ComfyUI'}
    if reset.exists() or 'error' in value:
        return {'torch_memory_error': value.get('error', 'peak reset not applied')}
    return {'torch_allocated_bytes': value['allocated'], 'torch_reserved_bytes': value['reserved']}


class JobClient:
    """Keep loaders resident, but rerun identical inputs after scratch cleanup."""
    def __init__(self, client, job_id):
        self.client, self.job_id = client, job_id

    def __getattr__(self, name):
        return getattr(self.client, name)

    def upload_image(self, data, name=None):
        # A content-only name reuses Comfy's completed graph cache, whose output
        # files were already removed. Unique names invalidate conditioning and
        # sampling without changing bytes, seed, precision or model residency.
        return self.client.upload_image(data, self.job_id + '-' + (name or 'input.png'))

    def submit(self, graph, prompt_id):
        # Comfy caches output-node file references too. Scratch is removed after
        # import, so a repeated graph must write fresh files even when upstream
        # tensors/models can be reused. PreviewImage has no filename input;
        # use its lossless SaveImage equivalent inside this private worker.
        graph = json.loads(json.dumps(graph))
        for node_id, node in graph.items():
            if node['class_type'] == 'PreviewImage':
                node['class_type'] = 'SaveImage'
            if node['class_type'] in ('SaveImage', 'SaveVideo', 'SaveAudio'):
                inputs = node.setdefault('inputs', {})
                prefix = relative_path(inputs.get('filename_prefix') or 'output')
                inputs['filename_prefix'] = self.job_id + '/' + relative_path(node_id) + '/' + prefix
        return self.client.submit(graph, prompt_id)


class DiskJob:
    def __init__(self, request, root, progress):
        self.id, self.payload = request['job_id'], request['payload']
        self.inputs = request.get('inputs', {})
        self.ext = request.get('ext', {}) or {}          # comfy_engine (contract gate) reads job.ext_params()
        self.root, self.notify = Path(root), progress
        self.artifacts = []
        self.cancelled, self.abort_reason = False, None

    def input_bytes(self, name):
        entry = self.inputs[name]
        path = self.root / relative_path(entry['path'])
        verify(path, entry)
        return path.read_bytes()

    def ext_params(self, implementation, version=1):
        entry = self.ext.get(implementation) or {}
        if entry and entry.get('v', 1) > version:
            raise ValueError(f'ext {implementation} version {entry["v"]}; this runtime takes up to {version}')
        return dict(entry.get('params') or {})

    def log(self, message):
        pass  # the SDK may include node errors; do not export content in operational logs

    def progress(self, message, **kwargs):
        self.notify({'phase': message, 'current': kwargs.get('current'), 'total': kwargs.get('total')})

    def artifact(self, data, role, mime, **meta):
        # Python's MIME database differs across Windows/Linux/macOS.
        if mime == 'application/octet-stream' and meta.get('kind') == 'audio':
            mime = {'.flac': 'audio/flac', '.wav': 'audio/wav', '.mp3': 'audio/mpeg'}.get(
                Path(meta.get('filename', '')).suffix.lower(), mime)
        if len(data) + sum(a['bytes'] for a in self.artifacts) > 2 * 1024**3:
            raise ValueError('job output exceeds the admitted 2 GiB transfer allowance')
        index = len(self.artifacts)
        filename = f'outputs/{index:03d}' + (mimetypes.guess_extension(mime) or '.bin')
        path = self.root / filename
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open('wb') as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        self.artifacts.append({'path': filename, 'bytes': len(data), 'sha256': digest(path),
                               'role': role, 'mime': mime, **meta})


AUDITED_NODES = {'UNETLoader', 'CLIPLoader', 'VAELoader', 'ExampleVideoReferenceToVideo',
    'ExampleVideoImageToVideo', 'ExampleVideoSigmaShift', 'ImageScale',

    'BasicGuider', 'KSamplerSelect', 'BasicScheduler', 'RandomNoise', 'SamplerCustomAdvanced',
    'VAEDecode', 'VAEDecodeAudio', 'CreateVideo', 'SaveVideo', 'SaveAudio', 'LoadImage', 'LoadAudio',
    'EmptyImage', 'SaveImage', 'PreviewImage'}


def validate_workflow(graph):
    if not graph or len(graph) > 64:
        raise ValueError('workflow must contain 1–64 audited native nodes')
    for node in graph.values():
        if node.get('class_type') not in AUDITED_NODES:
            raise ValueError('workflow uses an unaudited node; extend the stack audit first')
        prefix = node.get('inputs', {}).get('filename_prefix')
        if prefix:
            relative_path(prefix)


def required_models(graph):
    fields = {'unet_name': 'diffusion_models', 'clip_name': 'text_encoders', 'vae_name': 'vae'}
    return {folder + '/' + relative_path(value) for node in graph.values()
            for key, value in node.get('inputs', {}).items() if key in fields
            for folder in [fields[key]]}

"""RunPod pods as the paid runpod-render pool: blender.render@1.

One job is one chunk of frames. The engine rents a pod for the job's card (RTX 5090 on community cloud by
default; a job names another with ext.mq-runpod.params.gpu / .cloud), sends the scene, script and assets to the
pod's agent (engines/runpod_backend/agent.py), follows the render, downloads every output file and checks its
SHA-256, then keeps the pod warm for the next chunk. A pod idle past --keep-warm seconds is deleted.

    RUNPOD_API_KEY=... MQ_ENGINE_CONFIG=data/runpod-render.engine.json \
      .venv/bin/python -m engines.runpod_engine --state-dir data/runpod

The pool's budget counts RunPod's actual spend this month (engines/runpod_backend/billing.py), refreshed
every 10 minutes; RunPod's own account limits stop anything beyond.
"""
import argparse
import hashlib
import json
import re
import signal
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / 'sdk')]
from mq_engine import Engine, TaskFailed, TaskType, Uncertain  # noqa: E402
from machine_queue.locking import single_instance  # noqa: E402
from machine_queue.programs import bundle_dir, sha256_file  # noqa: E402
from engines.modal_backend.core import atomic_json  # noqa: E402
from engines.runpod_backend import billing  # noqa: E402
from engines.runpod_backend.api import ApiError, RunPod  # noqa: E402
from engines.runpod_backend.pods import Pods, poll  # noqa: E402

IMPLEMENTATION = 'mq-runpod'
IMAGE_FILES = ('docker/runpod-blender/Dockerfile', 'engines/runpod_backend/agent.py')
CLOUDS = ('COMMUNITY', 'SECURE')
GPU_ID = re.compile(r'[A-Za-z0-9 ._-]{2,80}')
SLOTS = ['script'] + [f'asset{i}' for i in range(1, 9)]


def image_tag(root=ROOT):
    """agent-<16 hex>: the same tag .github/workflows/runpod-images.yml gives the image built from these files."""
    h = hashlib.sha256()
    for name in IMAGE_FILES:
        h.update((root / name).read_bytes())
    return 'agent-' + h.hexdigest()[:16]


def offer(default_gpu):
    return {'implementation': IMPLEMENTATION, 'revision': 1, 'ext': {IMPLEMENTATION: 1},
            'facts': {'provider': 'runpod', 'device': 'cuda', 'accelerator': default_gpu, 'arch': 'x86_64',
                      'os': 'linux'}}


class Renderer:
    def __init__(self, pods, state_dir, default_gpu, default_cloud, sleep=time.sleep):
        self.pods, self.default_gpu, self.default_cloud, self.sleep = pods, default_gpu, default_cloud, sleep
        self.records = Path(state_dir) / 'jobs'
        self.records.mkdir(parents=True, exist_ok=True)

    def choice(self, job):
        params = job.ext_params(IMPLEMENTATION)
        if set(params) - {'gpu', 'cloud'}:
            raise TaskFailed('ext.mq-runpod.params takes gpu and cloud only')
        gpu = params.get('gpu', self.default_gpu)
        cloud = params.get('cloud', self.default_cloud)
        if not isinstance(gpu, str) or not GPU_ID.fullmatch(gpu):
            raise TaskFailed('gpu is a RunPod GPU type id, e.g. "NVIDIA GeForce RTX 5090"')
        if cloud not in CLOUDS:
            raise TaskFailed('cloud is COMMUNITY or SECURE')
        return gpu, cloud

    def files(self, job):
        """{name in the job folder: local path} for the script and assets; the scene is separate."""
        names = job.payload.get('names') or {}
        out = {}
        for slot in SLOTS:
            if slot in job.inputs:
                name = names.get(slot, 'render.py' if slot == 'script' else slot)
                if name in out or name == 'scene.blend':
                    raise TaskFailed(f'two files would be called {name!r}')
                out[name] = (slot, job.input_path(slot))
            elif slot in names:
                raise TaskFailed(f'names.{slot} given but no {slot} input')
        if 'script' not in job.inputs:
            raise TaskFailed('missing input script')
        return out

    def run(self, job):
        gpu, cloud = self.choice(job)
        scene = job.input_path('scene')
        files = self.files(job)
        digests = {'scene.blend': sha256_file(scene)}
        paths = {digests['scene.blend']: scene}
        for name, (_, path) in files.items():
            digests[name] = sha256_file(path)
            paths[digests[name]] = path
        script = next(n for n, (slot, _) in files.items() if slot == 'script')
        spec = {'id': job.id, 'scene': digests['scene.blend'], 'script': digests[script], 'script_name': script,
                'assets': {n: d for n, d in digests.items() if n not in ('scene.blend', script)},
                'frames': job.payload['frames'], 'args': job.payload.get('args') or {}}
        job.progress(f'Renting a {gpu} ({cloud.lower()} cloud)', force=True)
        pid = self.pods.acquire(gpu, cloud, job.check, lambda m: job.progress(m, force=True))
        atomic_json(self.records / f'{job.id}.json', {'pod': pid, 'spec': spec})
        healthy = False
        try:
            agent = self.pods.agent(pid)
            for sha, path in paths.items():
                job.check()
                if not agent.has(sha):
                    job.progress(f'Uploading {Path(path).name} ({Path(path).stat().st_size >> 20} MiB)', force=True)
                    self.upload(agent, sha, path)
            agent.start(spec)
            result = self.follow(job, pid, agent, spec)
            healthy = True
            return result
        finally:
            self.pods.release(pid, healthy)
            (self.records / f'{job.id}.json').unlink(missing_ok=True)

    def upload(self, agent, sha, path, attempts=3):
        for attempt in range(attempts):
            try:
                return agent.put(sha, path)
            except (ApiError, OSError) as exc:
                if attempt == attempts - 1:
                    raise TaskFailed(f'upload of {Path(path).name} failed: {exc}') from None
                self.sleep(5)

    def follow(self, job, pid, agent, spec):
        started = time.monotonic()
        total = len(spec['frames'])

        def progress(st):
            job.progress(f'Rendering on {self.pods.pods[pid].get("gpu_seen") or pid}: {st["done"]}/{total} frames',
                         current=st['done'], total=total)
        st = poll(agent, job.id, job.check, progress, sleep=self.sleep)
        job.log(st.get('log', ''))
        if st['state'] != 'done':
            agent.remove(job.id)
            raise TaskFailed(f'Blender exited {st.get("returncode")} on pod {pid}; the log has its last lines')
        out = job.work_dir / 'out'
        listed = st.get('files') or []
        for i, f in enumerate(listed):
            job.check()
            job.progress(f'Downloading {f["path"]}', current=i + 1, total=len(listed))
            dest = out / f['path']
            if not dest.resolve().is_relative_to(out.resolve()):
                raise TaskFailed(f'unsafe output path {f["path"]!r}')
            agent.fetch(job.id, f['path'], dest)
            if dest.stat().st_size != f['bytes'] or sha256_file(dest) != f['sha256']:
                raise TaskFailed(f'{f["path"]} arrived damaged (size or SHA-256 differs)')
        agent.remove(job.id)
        if not listed:
            raise TaskFailed('the script wrote nothing to out_dir')
        for tar in bundle_dir(out, [out / f['path'] for f in listed], job.work_dir / 'bundles'):
            job.artifact(tar, 'frames', 'application/x-tar')
        pod = self.pods.pods.get(pid, {})
        secs = [float(m) for m in re.findall(r'RENDER_SECONDS\s*([0-9.]+)', st.get('log', ''))]
        report = {'frames': spec['frames'], 'files': len(listed), 'bytes': sum(f['bytes'] for f in listed),
                  'pod': pid, 'gpu': pod.get('gpu_seen') or pod.get('gpu'), 'cloud': pod.get('cloud'),
                  'data_center': pod.get('data_center'), 'device': pod.get('device'),
                  'pod_rate_usd_per_hour': pod.get('cost_per_hr'),
                  'render_wall_s': round(st['finished'] - st['started'], 1) if st.get('finished') else None,
                  'job_wall_s': round(time.monotonic() - started, 1),
                  'mean_frame_s': round(sum(secs) / len(secs), 2) if secs else None}
        job.artifact(json.dumps(report, indent=1).encode(), 'report', 'application/json')
        return {'runpod': report}

    def recover(self, job):
        """After a restart: pick the render back up from its pod if both are still there."""
        path = self.records / f'{job.id}.json'
        if not path.exists():
            return self.run(job)   # it never reached a pod
        rec = json.loads(path.read_text())
        pid = rec['pod']
        if not self.pods.claim(pid):
            raise Uncertain(f'pod {pid} is no longer recorded; check RunPod before reconciling')
        healthy = False
        try:
            agent = self.pods.agent(pid)
            try:
                agent.status(job.id)
            except (ApiError, OSError) as exc:
                raise Uncertain(f'pod {pid} does not know this job any more ({exc})') from None
            result = self.follow(job, pid, agent, rec['spec'])
            healthy = True
            return result
        finally:
            self.pods.release(pid, healthy)
            path.unlink(missing_ok=True)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--config', default=None, help='engine config (default MQ_ENGINE_CONFIG)')
    p.add_argument('--state-dir', type=Path, required=True)
    p.add_argument('--queue-data', type=Path, default=ROOT / 'data')
    p.add_argument('--image-repo', default='ghcr.io/example-org/mq-runpod-blender')
    p.add_argument('--registry', default=None, help='RunPod registry credential id for a private image')
    p.add_argument('--max-pods', type=int, default=2, help='pods (and so jobs) at once')
    p.add_argument('--keep-warm', type=int, default=180, help='seconds an idle pod waits for the next chunk')
    p.add_argument('--gpu', default='NVIDIA GeForce RTX 5090')
    p.add_argument('--cloud', default='COMMUNITY', choices=CLOUDS)
    a = p.parse_args()
    a.state_dir.mkdir(parents=True, exist_ok=True)
    with single_instance(a.state_dir / 'engine.lock'):
        run(a)


def run(a):
    api = RunPod()
    image = f'{a.image_repo}:{image_tag()}'
    pods = Pods(api, a.state_dir, image, registry=a.registry, keep_warm=a.keep_warm)
    renderer = Renderer(pods, a.state_dir, a.gpu, a.cloud)
    task = TaskType('blender.render@1', 'Render Blender frames on a rented RunPod GPU (paid)', None, renderer.run,
                    resources='remote', stack='runpod-blender', offer=offer(a.gpu))
    engine = Engine([task], version='1.0', config=a.config, concurrency=a.max_pods, state_dir=a.state_dir / 'engine',
                    recover=renderer.recover, capabilities=lambda: {'runpod_image': image})
    signal.signal(signal.SIGTERM, lambda *_: engine.shutdown())
    signal.signal(signal.SIGINT, lambda *_: engine.shutdown())
    status = {'error': None, 'billing': None}

    def save_status():
        atomic_json(a.state_dir / 'status.json', {'updated': time.time(), 'image': image, 'pods': pods.public(),
                                                   'strays': pods.strays, **status})

    def housekeeping():
        ticks = 0
        while True:
            if ticks % 20 == 0:
                try:
                    status['billing'] = billing.refresh(a.queue_data, api)
                except Exception as exc:
                    print(f'billing refresh: {type(exc).__name__}: {exc}', flush=True)
            try:
                if pods.reap():
                    print(f'stray mq-runpod pods not in this engine\'s record (not deleted): {pods.strays}', flush=True)
                status['error'] = None
            except Exception as exc:
                status['error'] = f'{type(exc).__name__}: {exc}'
            save_status()
            ticks += 1
            if engine.stop.wait(30):
                return
    keeper = threading.Thread(target=housekeeping, name='runpod-housekeeping', daemon=True)
    keeper.start()
    print(f'RunPod engine ready: image {image}, up to {a.max_pods} pods, explicit paid-pool submissions only', flush=True)
    try:
        engine.run()
    finally:
        engine.shutdown()
        keeper.join(timeout=10)
        pods.shutdown()
        save_status()


if __name__ == '__main__':
    main()

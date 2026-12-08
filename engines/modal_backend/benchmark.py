"""Reproduce an existing application workflow through Machine Queue, never direct GPU calls."""
import argparse
import importlib.util
import json
import shutil
import subprocess
import sys
import time
import uuid
from pathlib import Path

from .core import atomic_json, digest, record

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'sdk'))


def prepare(scene_dir, dest):
    """Freeze an existing A2, seed 11, 20-step office workflow and its input bytes."""
    scene = Path(scene_dir).resolve()
    dest = Path(dest).resolve()
    dest.mkdir(parents=True, exist_ok=True)
    sys.path.insert(0, str(scene))
    spec = importlib.util.spec_from_file_location('modal_benchmark_source', scene / 'brief_test2.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    graph, files = module.build('A2', 11, steps=20)
    assets = {}
    for name, source in files.items():
        source = Path(source)
        target = dest / (name + source.suffix)
        shutil.copyfile(source, target)
        assets[name] = {'path': target.name, 'bytes': target.stat().st_size, 'sha256': digest(target)}
    revision = subprocess.check_output(['git', '-C', str(scene), 'rev-parse', 'HEAD'], text=True).strip()
    manifest = {'payload': {'graph': graph, 'input_names': {k: v['path'] for k, v in assets.items()}},
        'inputs': assets, 'source_revision': revision,
        'source_files': {name: digest(scene/name) for name in ('brief_test2.py', 'render.py', 'guide_tests.py')},
        'quality': {'seed': 11, 'steps': 20, 'sampler': 'res_multistep', 'scheduler': 'simple',
            'width': 864, 'height': 480, 'frames': 158, 'fps': 24, 'batch': 1, 'adapters': [],
            'precision': 'existing fp8 UNet / NVFP4 text encoder / fp16 video VAE / fp32 audio VAE',
            'offload': 'ComfyUI default memory management; no overrides'}}
    atomic_json(dest / 'benchmark.json', manifest)
    print(str(dest / 'benchmark.json'), flush=True)


def run(manifest_path, pool, dest, label, key):
    import mq_client
    from .core import verify
    manifest_path, dest = Path(manifest_path), Path(dest)
    spec = json.loads(manifest_path.read_text())
    files = {}
    for name, entry in spec['inputs'].items():
        path = manifest_path.parent / entry['path']
        verify(path, entry)
        files[name] = path
    dest.mkdir(parents=True, exist_ok=True)
    q = mq_client.connect()
    paid = pool == 'modal-render'
    fields = {'cost_estimate_cents': 100, 'cost_cap_cents': 190} if paid else {}
    atomic_json(dest / 'benchmark.json', spec)
    submitted = time.time()
    job = q.submit('comfy_workflow', spec['payload'], files=files, pool=pool,
        name='Modal comparison ' + label, purpose='Exact workflow latency/quality baseline',
        idempotency_key=key, timeout_seconds=1800, output_timeout_seconds=300, **fields)
    atomic_json(dest / 'submission.json', {'job_id': job['id'], 'local_submit': submitted,
                                         'benchmark_sha256': digest(manifest_path), 'label': label})
    print(json.dumps({'job_id': job['id'], 'state': job['state']}), flush=True)
    return job


def collect(dest):
    import mq_client
    dest = Path(dest)
    submitted = json.loads((dest/'submission.json').read_text())
    q = mq_client.connect()
    state = q.job(submitted['job_id'])
    if state['state'] not in ('succeeded', 'failed', 'cancelled', 'uncertain', 'lost'):
        print(json.dumps({'job_id': state['id'], 'state': state['state'], 'progress': state.get('progress')}), flush=True)
        return
    if (dest/'result.json').exists():
        print('Result already collected; no duplicate measurement', flush=True)
        return
    if state['state'] == 'succeeded':
        from .adapter import validate_media
        paths = q.fetch(state, dest)
        fixture = json.loads((dest/'benchmark.json').read_text())
        quality = fixture.get('quality', {})
        videos = 0
        for path in paths.values():
            if path.suffix.lower() in ('.mp4', '.webm', '.mov'):
                expected = {k: quality[k] for k in ('width', 'height', 'frames', 'fps')}
                expected['audio'] = True
                validate_media(path, 'video/mp4', expected)
                videos += 1
            elif path.suffix.lower() in ('.wav', '.flac', '.mp3', '.m4a'):
                validate_media(path, 'audio/wav')
        if not videos:
            raise ValueError('benchmark has no decodable video; leave queue artifacts unacknowledged')
        q.ack(state['id'])
    atomic_json(dest/'result.json', state)
    record(dest.parent/'measurements.jsonl', **submitted, outcome=state['state'],
           artifact_verified_at=time.time() if state['state']=='succeeded' else None,
           review_ready=None, review_status='existing review-page import still required',
           queue_created=state.get('created'), queue_started=state.get('started'),
           queue_finished=state.get('updated'), provider_cost_usd=None)
    print(json.dumps({'job_id': state['id'], 'state': state['state']}), flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    s = p.add_subparsers(dest='command', required=True)
    a = s.add_parser('prepare'); a.add_argument('scene_dir'); a.add_argument('dest')
    a = s.add_parser('run'); a.add_argument('manifest'); a.add_argument('--pool', required=True,
        choices=['worker-gpu', 'mac-gpu', 'modal-render']); a.add_argument('--dest', required=True)
    a.add_argument('--label', required=True); a.add_argument('--key', required=True)
    a = s.add_parser('collect'); a.add_argument('dest')
    a = p.parse_args()
    if a.command == 'prepare': prepare(a.scene_dir, a.dest)
    elif a.command == 'run': run(a.manifest, a.pool, a.dest, a.label, a.key)
    else: collect(a.dest)


if __name__ == '__main__':
    main()

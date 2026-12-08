"""Explicit setup, staging, mode and cleanup controls; never submits a render."""
import argparse
import io
import json
import time
from pathlib import Path
from .core import Ledger, digest, relative_path, verify
from .adapter import APP, ENV, ModalTransport


def stage_models(manifest_path, source_root, state_dir):
    import modal
    manifest = json.loads(Path(manifest_path).read_text())
    root = Path(source_root).resolve()
    gib = sum(x['bytes'] for x in manifest['files']) / 1024**3
    Ledger(Path(state_dir)/'budget.sqlite').reserve('model-storage-7days', max(0.90, round(gib*0.09*7/30, 2)),
        {'purpose': '39.54 GiB staged weights, first seven days; continuing storage separately disclosed'})
    volume = modal.Volume.from_name(APP + '-models', environment_name=ENV)
    try:
        old = json.loads(b''.join(volume.read_file('/manifest.json')))
    except FileNotFoundError:
        old = {'files': []}
    prior = {x['path']: x for x in old['files']}
    uploads = []
    for entry in manifest['files']:
        rel = relative_path(entry['path'])
        src = (root / rel).resolve()
        if not src.is_relative_to(root):
            raise ValueError('source symlink escapes the explicit model root')
        verify(src, entry)
        if prior.get(rel) != entry:
            uploads.append((src, '/' + rel))
    with volume.batch_upload(force=True) as batch:
        for src, dest in uploads:
            batch.put_file(src, dest)
        batch.put_file(io.BytesIO(json.dumps(manifest, sort_keys=True).encode()), '/manifest.json')
    print(json.dumps({'uploaded_files': len(uploads), 'manifest': manifest_path}), flush=True)


def set_mode(mode, seconds=180):
    import modal
    transport = ModalTransport()
    if mode == 'interactive':
        if not 120 <= seconds <= 300:
            raise ValueError('interactive session must expire in 120–300 seconds')
        # Record the expiry BEFORE increasing the tail, so a disconnected client
        # cannot lose the CPU watchdog's expiry record.
        if transport.state.get('interactive_until', 0) > time.time():
            raise ValueError('interactive mode is already active; let it expire before extending')
        deadline = time.time() + seconds
        transport.state['interactive_until'] = deadline
        watchdog = modal.Function.from_name(APP, 'expire_interactive', environment_name=ENV)
        # Spawn before increasing the tail. An uncertain spawn never warms the GPU.
        watchdog.spawn(deadline)
        tail = seconds
    else:
        tail = 20
    transport.function.update_autoscaler(min_containers=0, buffer_containers=0,
                                         max_containers=1, scaledown_window=tail)
    if mode != 'interactive':
        transport.state['interactive_until'] = 0
    print(json.dumps({'mode': mode, 'idle_tail_seconds': tail}), flush=True)


def cleanup(job_id, grace_seconds=3600):
    import uuid
    if str(uuid.UUID(job_id)) != job_id:
        raise ValueError('canonical job UUID required')
    t = ModalTransport()
    try:
        marker = json.loads(b''.join(t.volume.read_file(f'/{job_id}/retrieved.json')))
        retrieved = marker['retrieved_at']
    except FileNotFoundError:
        retrieved = 0
    if not retrieved or time.time() - retrieved < grace_seconds:
        raise ValueError('verified retrieval and retry grace period required')
    # Keep the tiny completion/idempotency tombstone; remove only heavy payloads.
    for directory in ('inputs', 'outputs'):
        try:
            t.volume.remove_file(f'/{job_id}/{directory}', recursive=True)
        except FileNotFoundError:
            pass
    for name in ('request.json', 'private-runtime.log', 'private-exception.log'):
        try:
            t.volume.remove_file(f'/{job_id}/{name}')
        except FileNotFoundError:
            pass
    print(json.dumps({'job_id': job_id, 'removed': ['inputs', 'outputs'], 'kept': ['complete.json', 'started.json']}))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest='command', required=True)
    s = sub.add_parser('stage')
    s.add_argument('manifest'); s.add_argument('source_root'); s.add_argument('--state-dir', required=True)
    s = sub.add_parser('mode'); s.add_argument('mode', choices=['economy', 'interactive'])
    s.add_argument('--seconds', type=int, default=180)
    s = sub.add_parser('cleanup'); s.add_argument('job_id'); s.add_argument('--grace-seconds', type=int, default=3600)
    sub.add_parser('status'); sub.add_parser('stop')
    s = sub.add_parser('budget'); s.add_argument('ledger')
    a = p.parse_args()
    if a.command == 'stage':
        stage_models(a.manifest, a.source_root, a.state_dir)
    elif a.command == 'mode':
        set_mode(a.mode, a.seconds)
    elif a.command == 'cleanup':
        if a.grace_seconds < 3600:
            raise ValueError('minimum retry grace is one hour')
        cleanup(a.job_id, a.grace_seconds)
    elif a.command == 'status':
        t = ModalTransport()
        print(t.function.get_current_stats())
    elif a.command == 'stop':
        # Does not cancel arbitrary workspace apps. Stop admissions in the queue first.
        t = ModalTransport()
        t.state['interactive_until'] = 0
        t.function.update_autoscaler(min_containers=0, buffer_containers=0, max_containers=0)
        print('Admissions disabled. Cancel each active project job through Machine Queue; verify status before switching GPU.')
    elif a.command == 'budget':
        print(json.dumps(Ledger(a.ledger).summary(), indent=2))


if __name__ == '__main__':
    main()

#!/usr/bin/env python3
"""Move finished work off a short-of-space machine into WORKER-GPU's archive (/var/lib/machine-queue/archive), verified, and get it back.
Standard library only; runs on file.archive@1 / file.restore@1 (engines/checksum_engine.py).

    python3 sdk/mq_archive.py put <file or folder> ... [--dry-run]
    python3 sdk/mq_archive.py get <file or folder> ...
    python3 sdk/mq_archive.py list [folder]

Paths are named by where they sit under /path/to/projects (MQ_ARCHIVE_BASE): /path/to/example-app/out/x is
archived at /var/lib/machine-queue/archive/example-app/out/x.

put   hashes every file (SHA-256), sends them in tar bundles of at most 1.5 GiB, and waits for WORKER-GPU's receipt:
      every file checked after extraction and again after its move into the archive. Only then does it write
      ARCHIVED.json in the folder (file names, sizes, hashes, where they went) and delete those local files.
      A file that changed after it was hashed is kept. Dot files are skipped. Nothing is deleted on any failure.
get   restores files listed in ARCHIVED.json stubs (all of a folder, or one file), checks each against its
      recorded hash, puts it back and drops it from the stub. The archive keeps its copy.
Scratch tars go to <project>/.tmp/archive/.
"""
import hashlib
import io
import json
import os
import re
import shutil
import sys
import tarfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import mq_client  # noqa: E402

BASE = Path(os.environ.get('MQ_ARCHIVE_BASE', Path.home() / 'dev/projects')).resolve()
POOL = os.environ.get('MQ_ARCHIVE_POOL', 'worker-cpu')
STUB = 'ARCHIVED.json'
BUNDLE_BYTES = 1536 << 20
MAX_FILE = 1900 << 20
SAFE_PART = r'[A-Za-z0-9_][A-Za-z0-9 ._+-]*'


def patient(action, seconds=2700):
    """Retry while a queue is away: unreachable, or its pool briefly unknown to the gateway while it restarts.
    Safe for submits too: each carries an idempotency key, so a repeat returns the same job."""
    deadline = time.monotonic() + seconds
    while True:
        try:
            return action()
        except Exception as e:
            away = mq_client.unreachable(e) or 'unknown pool' in str(e) or "no tool file_" in str(e)
            if not away or time.monotonic() >= deadline:
                raise
            print(f'  queue away ({str(e)[:80]}); retrying', flush=True)
            time.sleep(30)


def rel_to_base(p):
    p = Path(p).resolve()
    try:
        rel = p.relative_to(BASE)
    except ValueError:
        sys.exit(f'{p} is not under {BASE}')
    if not rel.parts:
        sys.exit('refusing to archive the whole base folder')
    return rel


def scratch(rel):
    d = BASE / rel.parts[0] / '.tmp' / 'archive'
    d.mkdir(parents=True, exist_ok=True)
    return d


def sha256(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        while block := f.read(1 << 20):
            h.update(block)
    return h.hexdigest()


def gib(n):
    return f'{n / (1 << 30):.2f} GiB'


def load_stub(folder):
    p = Path(folder) / STUB
    return json.loads(p.read_text()) if p.is_file() else None


def save_stub(folder, stub):
    p = Path(folder) / STUB
    if not stub['files']:
        p.unlink(missing_ok=True)
        return
    tmp = p.with_suffix('.json.part')
    tmp.write_text(json.dumps(stub, indent=1, sort_keys=True))
    os.replace(tmp, p)


def collect(target):
    """(folder holding the stub, {relpath: Path}) for a file or folder."""
    target = Path(target).resolve()
    if target.is_file():
        return target.parent, {target.name: target}
    if not target.is_dir():
        sys.exit(f'{target}: no such file or folder')
    files, skipped = {}, 0
    for p in sorted(target.rglob('*')):
        rel = p.relative_to(target)
        if p.name == STUB or any(part.startswith('.') for part in rel.parts):
            skipped += p.is_file()
            continue
        if p.is_symlink() or not p.is_file():
            continue
        files[rel.as_posix()] = p
    if skipped:
        print(f'  skipping {skipped} dot or stub files', flush=True)
    return target, files


def put(targets, dry_run=False):
    q = None if dry_run else mq_client.connect()
    for target in targets:
        folder, files = collect(target)
        rel = rel_to_base(folder)
        bad = [r for r in files if not all(re.fullmatch(SAFE_PART, part) for part in r.split('/'))]
        bad += [f'{r} (folder name)' for r in [rel.as_posix()] if not all(re.fullmatch(SAFE_PART, x) for x in rel.parts)]
        big = [r for r, p in files.items() if p.stat().st_size > MAX_FILE]
        if bad or big:
            sys.exit(f'{folder}: cannot archive {bad[:5]} (unsupported names) {big[:5]} (over {gib(MAX_FILE)})')
        if not files:
            print(f'{folder}: nothing to archive'); continue
        total = sum(p.stat().st_size for p in files.values())
        print(f'{rel}: {len(files)} files, {gib(total)}', flush=True)
        if dry_run:
            continue
        record = {}
        for r, p in files.items():
            st = p.stat()
            record[r] = {'sha256': sha256(p), 'bytes': st.st_size, 'mtime_ns': st.st_mtime_ns}
        groups, size = [[]], 0
        for r in sorted(record):
            if groups[-1] and size + record[r]['bytes'] > BUNDLE_BYTES:
                groups.append([]); size = 0
            groups[-1].append(r); size += record[r]['bytes']
        jobs = []
        for group in groups:
            manifest = json.dumps({'files': {r: {'sha256': record[r]['sha256'], 'bytes': record[r]['bytes']} for r in group}},
                                  sort_keys=True, indent=1).encode()
            msha = hashlib.sha256(manifest).hexdigest()
            tar_path = scratch(rel) / f'{msha[:16]}.tar'
            with tarfile.open(tar_path, 'w') as tar:
                info = tarfile.TarInfo('MANIFEST.json'); info.size = len(manifest)
                tar.addfile(info, io.BytesIO(manifest))
                for r in group:
                    tar.add(files[r], arcname=r, recursive=False)
            job = patient(lambda: q.call('file_archive', {'path': rel.as_posix()}, files={'bundle': str(tar_path)}, wait=False, pool=POOL,
                         name=f'archive {rel.as_posix()[-60:]}', purpose='Offload finished work to the archive drive, verified.',
                         idempotency_key=f'archive-{msha}', timeout_seconds=7200, output_timeout_seconds=3600))
            print(f'  bundle {len(jobs) + 1}/{len(groups)}: {len(group)} files -> {job["id"]}', flush=True)
            jobs.append((job['id'], group, msha, tar_path))
        stub = load_stub(folder) or {'archive': POOL.split('-')[0], 'root': None, 'path': rel.as_posix(), 'files': {}}
        done = failed = 0
        for jid, group, msha, tar_path in jobs:
            state = patient(lambda: q.wait(jid))
            receipt = {}
            if state['state'] == 'succeeded':
                saved = q.fetch(state, scratch(rel) / 'receipts', roles=['receipt'])   # checked against its SHA-256
                receipt = json.loads(next(iter(saved.values())).read_text()) if saved else {}
            if not (receipt.get('verified') and receipt.get('manifest_sha256') == msha and receipt.get('files') == len(group)):
                failed += len(group)
                print(f'  FAILED {jid}: {state["state"]} {(state.get("result") or {}).get("error") or receipt}', flush=True)
                continue
            stub['root'] = receipt['root']
            for r in group:
                stub['files'][r] = {'sha256': record[r]['sha256'], 'bytes': record[r]['bytes'], 'job': jid,
                                    'archived_at': time.strftime('%Y-%m-%d %H:%M:%S')}
            save_stub(folder, stub)                                  # the record first, then the delete
            for r in group:
                st = files[r].stat()
                if (st.st_size, st.st_mtime_ns) != (record[r]['bytes'], record[r]['mtime_ns']):
                    print(f'  kept {r}: changed after it was hashed', flush=True)
                    del stub['files'][r]; continue
                files[r].unlink(); done += 1
            save_stub(folder, stub)
            q.ack(jid)
            tar_path.unlink(missing_ok=True)
        for d in sorted((p for p in folder.rglob('*') if p.is_dir()), key=lambda p: -len(p.parts)):
            if not any(d.iterdir()):
                d.rmdir()
        print(f'{rel}: archived and removed {done} files' + (f'; {failed} NOT archived (kept)' if failed else ''), flush=True)


def stubs_for(target):
    """[(stub folder, [relpaths])] of archived entries at or under target."""
    target = Path(target).resolve()
    out = []
    for anc in [target, *target.parents]:                    # an ancestor's stub covering target
        stub = load_stub(anc) if anc.is_dir() else None
        if stub and anc != target:
            pre = target.relative_to(anc).as_posix()
            names = [r for r in stub['files'] if r == pre or r.startswith(pre + '/')]
            if names:
                out.append((anc, names))
        if anc == BASE:
            break
    if target.is_dir():
        for s in sorted(target.rglob(STUB)):
            out.append((s.parent, sorted(json.loads(s.read_text())['files'])))
    return out


def get(targets):
    q = mq_client.connect()
    for target in targets:
        found = stubs_for(target)
        if not found:
            print(f'{target}: nothing archived here'); continue
        for folder, names in found:
            stub = load_stub(folder)
            rel = rel_to_base(folder)
            key = f'restore-{stub["path"]}-{time.time_ns()}'
            job = patient(lambda: q.call('file_restore', {'path': stub['path'], 'files': names}, wait=False, pool=POOL,
                         name=f'restore {stub["path"][-60:]}', purpose='Bring archived work back to this machine.',
                         idempotency_key=key, timeout_seconds=7200, output_timeout_seconds=3600))
            print(f'{rel}: restoring {len(names)} files -> {job["id"]}', flush=True)
            state = patient(lambda: q.wait(job['id']))
            if state['state'] != 'succeeded':
                print(f'  FAILED: {state["state"]} {(state.get("result") or {}).get("error")}', flush=True); continue
            work = scratch(rel) / f'restore-{time.time_ns()}'
            got = 0
            for tar_path in q.fetch(state, work).values():           # each checked against its SHA-256 on download
                with tarfile.open(tar_path) as tar:
                    for m in tar.getmembers():
                        if m.name == 'MANIFEST.json':
                            continue
                        want = stub['files'].get(m.name)
                        if not want or not m.isreg() or '..' in m.name.split('/') or m.name.startswith('/'):
                            print(f'  skipped unexpected {m.name}', flush=True); continue
                        part = work / 'files' / m.name
                        part.parent.mkdir(parents=True, exist_ok=True)
                        with tar.extractfile(m) as src, open(part, 'wb') as dst:
                            shutil.copyfileobj(src, dst, 1 << 20)
                        if sha256(part) != want['sha256']:
                            print(f'  BAD {m.name}: does not match its recorded hash; not restored', flush=True); continue
                        dest = folder / m.name
                        if dest.exists() and sha256(dest) != want['sha256']:
                            print(f'  kept local {m.name}: a different file is there now', flush=True); continue
                        dest.parent.mkdir(parents=True, exist_ok=True)
                        os.replace(part, dest)
                        del stub['files'][m.name]; got += 1
            save_stub(folder, stub)
            q.ack(job['id'])
            shutil.rmtree(work, ignore_errors=True)
            print(f'{rel}: restored {got}/{len(names)} files', flush=True)


def list_(target):
    target = Path(target or BASE).resolve()
    for s in sorted(target.rglob(STUB)):
        files = json.loads(s.read_text())['files']
        print(f'{s.parent.relative_to(BASE)}: {len(files)} files, {gib(sum(f["bytes"] for f in files.values()))}')


if __name__ == '__main__':
    args = sys.argv[1:]
    if not args or args[0] not in ('put', 'get', 'list'):
        sys.exit(__doc__)
    if args[0] == 'put':
        bad = 0
        for target in [a for a in args[1:] if a != '--dry-run']:          # one failed folder does not stop the rest
            try:
                put([target], '--dry-run' in args)
            except Exception as e:
                bad += 1; print(f'FAILED {target}: {e} (its files not yet confirmed stay)', flush=True)
        sys.exit(1 if bad else 0)
    elif args[0] == 'get':
        get(args[1:])
    else:
        list_(args[1] if len(args) > 1 else None)

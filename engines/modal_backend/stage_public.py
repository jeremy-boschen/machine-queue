"""Stage only byte-identical public weights near Modal; no GPU, no home credentials."""
import argparse
import json
import re
import time
from pathlib import Path
from .core import Ledger, atomic_json, digest, relative_path
from .adapter import APP, ENV

REVISION = 'e5eb578a89295337b8ff433a035929ce0279e0b6'


def download_script(manifest, root='/models', manifest_name='manifest.json'):
    script = '''import hashlib,json,os,urllib.request
from pathlib import Path
manifest = MANIFEST
root=Path(MODEL_ROOT)
def download(entry):
    path=root/entry['path']
    path.parent.mkdir(parents=True,exist_ok=True)
    def matches():
        if not path.exists() or path.stat().st_size!=entry['bytes']:return False
        h=hashlib.sha256()
        with path.open('rb') as f:
            for block in iter(lambda:f.read(8*1024*1024),b''):h.update(block)
        return h.hexdigest()==entry['sha256']
    if matches():
        print('Verified cached',entry['path'],flush=True);return
    url=entry.get('url') or ('https://huggingface.co/example-org/example-video/resolve/REVISION/'+entry['public_path']+'?download=true')
    print('Downloading',entry['path'],entry['bytes'],flush=True)
    partial=path.with_suffix(path.suffix+'.partial')
    h=hashlib.sha256();size=0;last=0
    with urllib.request.urlopen(url,timeout=60) as response,partial.open('wb') as out:
        while block:=response.read(8*1024*1024):
            size+=len(block)
            if size>entry['bytes']:raise ValueError('public weight exceeds declared size')
            out.write(block);h.update(block)
            if size-last>=1024**3:
                print('Progress',entry['path'],size,flush=True);last=size
        out.flush();os.fsync(out.fileno())
    if size!=entry['bytes'] or h.hexdigest()!=entry['sha256']:raise ValueError('public weight identity differs')
    os.replace(partial,path)
    print('Verified',entry['path'],flush=True)
from concurrent.futures import ThreadPoolExecutor
with ThreadPoolExecutor(max_workers=2) as pool:
    list(pool.map(download,manifest['files']))
p=root/(MANIFEST_NAME+'.partial')
with p.open('w') as f:
    f.write(json.dumps(manifest,sort_keys=True));f.flush();os.fsync(f.fileno())
os.replace(p,root/MANIFEST_NAME)
print('STAGING_VERIFIED',flush=True)
'''.replace('MANIFEST_NAME', repr(relative_path(manifest_name))).replace('MANIFEST', repr(manifest)).replace('REVISION', REVISION).replace('MODEL_ROOT', repr(str(root)))
    return script


def stage(manifest_path, state_dir):
    import modal
    manifest = json.loads(Path(manifest_path).read_text())
    if sum(e['bytes'] for e in manifest['files']) > 40*1024**3:
        raise ValueError('manifest exceeds the reserved 40 GiB storage profile')
    for entry in manifest['files']:
        relative_path(entry['path']); relative_path(entry['public_path'])
        if not re.fullmatch(r'[0-9a-f]{64}', entry['sha256']) or entry['bytes'] <= 0:
            raise ValueError('invalid immutable model identity')
    root = Path(state_dir)
    root.mkdir(parents=True, exist_ok=True)
    ledger = Ledger(root/'budget.sqlite')
    ledger.reserve('model-storage-7days', .90,
        {'purpose': '39.54 GiB staged weights, first seven days; continuing storage separately disclosed'})
    fingerprint = digest(manifest_path)
    journal = root/'staging.json'
    if journal.exists():
        old = json.loads(journal.read_text())
        if old['manifest_sha256'] != fingerprint:
            raise ValueError('different staging manifest; inspect existing operation first')
        if not old.get('sandbox_id'):
            raise ValueError('staging submission uncertain; reconcile before another attempt')
        sandbox = modal.Sandbox.from_id(old['sandbox_id'])
    else:
        ledger.reserve('public-staging:'+fingerprint, .25,
            {'purpose': 'bounded 900s CPU-only public download and SHA verification'})
        script = download_script(manifest)
        atomic_json(journal, {'manifest_sha256':fingerprint,'state':'submitting'})
        sandbox = modal.Sandbox.create('python','-u','-c',script,
            app=modal.App.lookup(APP,environment_name=ENV),
            image=modal.Image.debian_slim(python_version='3.12'),cpu=2,memory=256,
            timeout=900,volumes={'/models':modal.Volume.from_name(APP+'-models',environment_name=ENV)})
        atomic_json(journal, {'manifest_sha256':fingerprint,'sandbox_id':sandbox.object_id,'started':time.time()})
    for line in sandbox.stdout:
        print(line,end='',flush=True)
    for line in sandbox.stderr:
        print(line,end='',flush=True)
    sandbox.wait()
    if sandbox.returncode:
        raise RuntimeError('staging failed; retain journal and budget hold')
    volume=modal.Volume.from_name(APP+'-models',environment_name=ENV)
    remote=json.loads(b''.join(volume.read_file('/manifest.json')))
    if remote!=manifest:
        raise ValueError('persistent model manifest differs')
    atomic_json(root/'staging-verified.json', {'manifest_sha256':fingerprint,'completed':time.time()})
    print('Persistent model manifest verified; first worker will recheck file hashes',flush=True)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('manifest',type=Path)
    p.add_argument('--state-dir',type=Path,required=True)
    a=p.parse_args()
    stage(a.manifest,a.state_dir)


if __name__=='__main__':main()

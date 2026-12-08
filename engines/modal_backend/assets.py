"""CPU-only cloud assets, immutable receipts, resumable preparation and retention."""
import io
import json
import re
import time
from pathlib import Path
from urllib.parse import urlparse

from mq_engine import Uncertain
from .adapter import APP, ENV, digest_payload
from .core import atomic_json, relative_path, verify


def validate_catalog(value):
    from .runtime import AUDITED_NODES
    if value.get('version') != 1 or value.get('gpu') not in ('L40S', 'H100'):
        raise ValueError('unsupported cloud catalog version or GPU')
    pipelines = value.get('pipelines', {})
    if not pipelines or value.get('default_pipeline') not in pipelines:
        raise ValueError('catalog needs a registered default pipeline')
    known = {}
    for name, pipeline in pipelines.items():
        if not re.fullmatch(r'[a-z0-9][a-z0-9._-]{0,63}', name):
            raise ValueError('invalid pipeline name')
        if pipeline.get('runtime') != 'native-comfy-v1' or not pipeline.get('nodes') or set(pipeline['nodes']) - AUDITED_NODES:
            raise ValueError('pipeline requires a separately audited runtime')
        if not re.fullmatch(r'[0-9a-f]{64}', pipeline.get('runtime_sha256', '')):
            raise ValueError('pipeline needs a pinned runtime identity')
        for entry in pipeline['models']['files']:
            path = relative_path(entry['path'])
            if path.split('/')[0] not in ('diffusion_models', 'text_encoders', 'vae', 'adapters', 'checkpoints'):
                raise ValueError('model must use a supported model directory')
            if not isinstance(entry['bytes'], int) or entry['bytes'] <= 0 or not re.fullmatch(r'[0-9a-f]{64}', entry['sha256']):
                raise ValueError('invalid model identity')
            identity = (entry['bytes'], entry['sha256'])
            if path in known and known[path] != identity:
                raise ValueError('conflicting model paths; use immutable versioned filenames')
            known[path] = identity
            if 'url' in entry:
                url = urlparse(entry['url'])
                # Public immutable sources only; never embed credentials or signed URLs.
                if url.scheme != 'https' or url.netloc != 'huggingface.co' or not re.fullmatch(r'/[^/]+/[^/]+/resolve/[0-9a-f]{40}/.+', url.path) or url.query or url.fragment:
                    raise ValueError('public model URL must pin a Hugging Face commit')
            if 'local_path' in entry and not Path(entry['local_path']).is_absolute():
                raise ValueError('private upload needs an explicit absolute local path')
    return value


def identities(manifest):
    return {e['path']: (e['bytes'], e['sha256']) for e in manifest['files']}


class Assets:
    def __init__(self, state_dir, ledger, modal_module=None):
        if modal_module is None:
            import modal as modal_module
        self.modal = modal_module
        self.root, self.ledger = Path(state_dir), ledger
        self.volume = self.modal.Volume.from_name(APP + '-models', environment_name=ENV)

    def read_manifest(self):
        try:
            return json.loads(b''.join(self.volume.read_file('/manifest.json')))
        except FileNotFoundError:
            return {'files': []}

    def prepare(self, name, manifest, check=lambda: None, progress=lambda _: None):
        # All mutation is serialized by the controller's process lock. Models are
        # immutable: adding files is allowed; silently replacing weights is not.
        old = self.read_manifest()
        prior = identities(old)
        wanted = identities(manifest)
        for path in prior.keys() & wanted.keys():
            if prior[path] != wanted[path]:
                raise ValueError('stored model identity conflict; choose a new filename')
        missing = [e for e in manifest['files'] if e['path'] not in prior]
        if not missing:
            return  # GPU runtime verifies actual bytes before first use.
        # Model reload is unsafe while Comfy retains mmap handles. Drain naturally
        # before publishing additions; never kill an active render for preparation.
        function = self.modal.Function.from_name(APP, 'render', environment_name=ENV)
        deadline = time.monotonic() + 360
        while True:
            check()
            stats = function.get_current_stats()
            if not (stats.num_total_runners or stats.num_running_inputs or stats.backlog):
                break
            if time.monotonic() >= deadline:
                raise ValueError('cloud workers have not drained for model preparation')
            progress('Waiting for cloud worker to release model files')
            time.sleep(5)
        local = [e for e in missing if 'local_path' in e]
        public = [e for e in missing if 'local_path' not in e]
        if any('url' not in e for e in public):
            raise ValueError('missing model needs a pinned public URL or explicit local file')
        # Conservatively reserve incremental storage at list rate, even though
        # the account may still be within Modal's included storage allowance.
        key = digest_payload(manifest)
        size = sum(e['bytes'] for e in missing)
        self.ledger.reserve('asset-storage:' + key, max(.01, size/1024**3*.09*7/30),
                            {'bytes': size, 'purpose': 'incremental model storage seven days at list rate'})
        for entry in local:
            check()
            verify(entry['local_path'], entry)
            progress('Uploading verified private model: ' + entry['path'])
            with self.volume.batch_upload(force=True) as batch:
                batch.put_file(entry['local_path'], '/' + entry['path'])
        if public:
            self.download(key, public, check, progress)
        # Receipt contains identities only; no private home paths or credentials.
        clean = [{k: e[k] for k in ('path', 'bytes', 'sha256')} for e in missing]
        merged = {'files': old['files'] + clean}
        with self.volume.batch_upload(force=True) as batch:
            batch.put_file(io.BytesIO(json.dumps(merged, sort_keys=True).encode()), '/manifest.json')
        if identities(self.read_manifest()) != identities(merged):
            raise ValueError('persistent model catalog verification failed')
        atomic_json(self.root / 'assets' / (key + '-verified.json'), {'pipeline': name, 'verified_at': time.time(), 'files': clean})

    def download(self, key, entries, check, progress):
        from .stage_public import download_script
        path = self.root / 'assets' / (key + '.json')
        receipt = 'staging-' + key + '.json'
        manifest = {'files': entries}
        if path.exists():
            saved = json.loads(path.read_text())
            if not saved.get('sandbox_id'):
                raise Uncertain('model preparation submission uncertain; never resubmit automatically')
            sandbox = self.modal.Sandbox.from_id(saved['sandbox_id'])
        else:
            self.ledger.reserve('asset-download:' + key, .25, {'purpose': '900 second CPU-only model preparation'})
            atomic_json(path, {'phase': 'submitting'})
            try:
                sandbox = self.modal.Sandbox.create('python', '-u', '-c', download_script(manifest, manifest_name=receipt),
                    app=self.modal.App.lookup(APP, environment_name=ENV),
                    image=self.modal.Image.debian_slim(python_version='3.12'), cpu=(2, 2), memory=(256, 256),
                    timeout=900, volumes={'/models': self.volume})
            except Exception:
                raise Uncertain('model preparation submission outcome unknown; hold retained') from None
            atomic_json(path, {'sandbox_id': sandbox.object_id, 'started': time.time()})
        try:
            while sandbox.poll() is None:
                check()
                progress('CPU model download and verification in progress')
                time.sleep(5)
        except BaseException:
            # A cancelled preparation cannot leave billable CPU work untracked.
            sandbox.terminate()
            if sandbox.poll() is None:
                raise Uncertain('model preparation termination unconfirmed') from None
            raise
        if sandbox.returncode:
            raise ValueError('model preparation failed; inspect retained sandbox journal')
        actual = json.loads(b''.join(self.volume.read_file('/' + receipt)))
        if actual != manifest:
            raise ValueError('model preparation receipt mismatch')

    def cleanup_retrieved(self):
        from .admin import cleanup
        for path in self.root.glob('*.json'):
            row = json.loads(path.read_text())
            if not isinstance(row, dict):
                continue
            retrieved = row.get('retrieved_at')
            if retrieved and not row.get('cleaned_at') and time.time() - retrieved >= 3600:
                cleanup(path.stem)
                atomic_json(path, {**row, 'cleaned_at': time.time()})

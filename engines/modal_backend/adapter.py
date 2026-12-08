"""Home-side transport. Polls Modal metadata, never invokes the GPU for status."""
import json
import math
import os
import subprocess
import time
from pathlib import Path

from mq_engine import Cancelled, TaskFailed, Uncertain
from .core import ALLOWANCE, Ledger, atomic_json, digest, relative_path, verify, record

APP = 'mq-private-render'
ENV = 'mq-private-render'
# Modal's CUDA GPU names and the word nvidia-smi shows for each.
GPUS = {'T4': 'T4', 'L4': 'L4', 'A10G': 'A10G', 'L40S': 'L40S', 'A100-40GB': 'A100', 'A100-80GB': 'A100',
        'RTX-PRO-6000': 'RTX PRO 6000', 'H100': 'H100', 'H200': 'H200', 'B200': 'B200', 'B300': 'B300'}


class Adapter:
    def __init__(self, state_dir, transport=None, gpu='L40S'):
        if gpu not in GPUS:
            raise ValueError(f'unknown Modal GPU {gpu!r}; one of {", ".join(GPUS)}')
        self.gpu = gpu
        self.root = Path(state_dir)
        self.root.mkdir(parents=True, exist_ok=True)
        self.transport = transport or ModalTransport()
        self.ledger = Ledger(self.root / 'budget.sqlite', allowance=ALLOWANCE)

    def run(self, job):
        # Conservative admission: 900s execution + 240s initialization + 300s tail,
        # up to 4 CPUs/32GiB, plus transfer. Never release holds automatically.
        job.check()
        if job.spec.get('pool') != 'modal-render':
            raise TaskFailed('Modal rendering requires explicit paid pool modal-render')
        gpu = getattr(job, 'cloud_gpu', None) or self.gpu   # chosen per job (ext params "gpu"); default the deployed card
        if gpu not in GPUS:
            raise TaskFailed(f'unknown Modal GPU {gpu!r}; one of {", ".join(GPUS)}')
        cap = 1.10   # recorded in the ledger for audit only; admission is Modal's actual spend
        from .runtime import validate_workflow
        validate_workflow(job.payload['graph'])
        submitted = time.time()
        request = {'job_id': job.id, 'payload': job.payload, 'inputs': {}, 'expected_gpu': gpu}
        if hasattr(job, 'cloud_pipeline'):
            request['pipeline'] = job.cloud_pipeline
        if getattr(job, 'cloud_vram_cap_gib', None) is not None:
            request['vram_cap_gib'] = job.cloud_vram_cap_gib   # only when set: uncapped requests keep their fingerprint
        for slot in job.inputs:
            path = job.input_path(slot)
            request['inputs'][slot] = {'path': 'inputs/' + slot, 'bytes': path.stat().st_size,
                                      'sha256': digest(path)}
        if sum(x['bytes'] for x in request['inputs'].values()) > 1024**3:
            raise TaskFailed('job inputs exceed the admitted 1 GiB storage allowance')
        journal = self.root / (job.id + '.json')
        if journal.exists():
            old = json.loads(journal.read_text())
            if old.get('fingerprint') != digest_payload(request):
                raise TaskFailed('job ID reused with a different request')
            return self.recover(job)
        fingerprint = digest_payload(request)
        self.ledger.reserve(job.id, cap, {'request_sha256': fingerprint, 'gpu': gpu})
        # Write before spawn. If the client dies between spawn and saving its ID,
        # recovery is uncertain and cannot accidentally spawn another paid job.
        atomic_json(journal, {'state': 'submitting', 'fingerprint': fingerprint})
        try:
            self.transport.stage(job, request)
            call_id = self.transport.spawn(job.id, None if gpu == self.gpu else gpu)
        except Exception:
            raise Uncertain('Modal submission outcome unknown; budget reservation retained') from None
        atomic_json(journal, {'state': 'submitted', 'call_id': call_id, 'fingerprint': fingerprint,
                              'local_submit': submitted})
        return self.follow(job, call_id, submitted)

    def recover(self, job):
        path = self.root / (job.id + '.json')
        if not path.exists():
            raise Uncertain('No Modal submission journal; reconcile before any retry')
        row = json.loads(path.read_text())
        if not row.get('call_id'):
            raise Uncertain('Submission interrupted without a call ID; never resubmit automatically')
        return self.follow(job, row['call_id'], row.get('local_submit'))

    def follow(self, job, call_id, submitted):
        while True:
            if job.cancelled:
                try:
                    self.transport.cancel_and_confirm(call_id)
                    if hasattr(self.transport, 'state'):
                        self.transport.state[job.id] = {'phase': 'cancelled'}
                except Exception:
                    raise Uncertain('Remote cancellation not confirmed; reservation retained') from None
                raise Cancelled(job.abort_reason or 'cancelled')
            try:
                result = self.transport.poll(call_id)
            except TaskFailed:
                # A terminal exception can occur before the worker writes its
                # first state (for example a deployment/device mismatch).
                # Retire its watchdog so it cannot stop a later valid job.
                if hasattr(self.transport, 'state'):
                    self.transport.state[job.id] = {'phase': 'failed'}
                raise
            except Exception:
                raise Uncertain('Modal status unavailable; bounded remote work may still be running') from None
            if result is not None:
                break
            progress = self.transport.progress(job.id)
            steps = {k: progress[k] for k in ('current', 'total') if progress.get(k) is not None}
            job.progress(progress.get('phase', 'Waiting for Modal allocation'), force=True, **steps)
            job.wait(5)
        transfer = time.monotonic()
        if not result.get('artifacts'):
            raise TaskFailed('Modal render returned no artifacts')
        for entry in result['artifacts']:
            path = job.work_dir / relative_path(entry['path'])
            self.transport.download(job.id, entry['path'], path)
            verify(path, entry)
            if entry['mime'].startswith('image/'):
                from PIL import Image
                with Image.open(path) as img:
                    img.verify()
                with Image.open(path) as img:
                    img.load()
                    if img.width <= 0 or img.height <= 0:
                        raise ValueError('invalid image dimensions')
            if entry['mime'].startswith(('video/', 'audio/')):
                validate_media(path, entry['mime'], expected_media(job.payload, entry.get('node')))
            meta = {k: v for k, v in entry.items() if k not in ('path', 'mime', 'role')}
            job.artifact(path, entry['role'], entry['mime'], **meta)
        atomic_json(job.work_dir / 'verified.json', result)
        record(self.root / 'benchmarks.jsonl', job_id=job.id, call_id=call_id,
               local_submit=submitted, artifact_verified_at=time.time(), review_ready=None, home_transfer_seconds=time.monotonic()-transfer,
               outcome='verified', measured=result, provider_cost_usd=None,
               unavailable=['provider_allocation', 'model_read', 'device_transfer', 'compilation', 'idle_tail', 'teardown'])
        # Mark eligible for cleanup only after all artifacts are verified and imported.
        self.transport.mark_retrieved(job.id)
        journal = self.root / (job.id + '.json')
        row = json.loads(journal.read_text())
        atomic_json(journal, {**row, 'retrieved_at': row.get('retrieved_at', time.time())})
        # Costs come from Modal's billing API (billing.py), never our own arithmetic.
        return {'cost_basis': 'see Modal billing (python -m engines.modal_backend.billing)',
                **result['recipe'], 'modal': {k: v for k, v in result.items() if k != 'artifacts'}}


def digest_payload(value):
    import hashlib
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def expected_media(payload, output_node):
    """Resolve explicit native video output dimensions without guessing from other nodes."""
    graph = payload.get('graph', {})
    outputs = graph.get(output_node, {}).get('inputs', {})
    video_link = outputs.get('video')
    video = graph.get(video_link[0], {}).get('inputs', {}) if isinstance(video_link, list) else {}
    vid_nodes = [n['inputs'] for n in graph.values() if n.get('class_type') == 'ExampleVideoReferenceToVideo']
    if len(vid_nodes) != 1 or not video:
        return {}
    return {'width': vid_nodes[0]['width'], 'height': vid_nodes[0]['height'], 'frames': vid_nodes[0]['length'],
            'fps': video['fps'], 'audio': 'audio' in video}


def validate_media(path, mime, expected=None):
    r = subprocess.run(['ffprobe', '-v', 'error', '-count_frames', '-show_streams', '-show_format', '-of', 'json', str(path)],
                       capture_output=True, check=True, timeout=60)
    data = json.loads(r.stdout)
    streams = data.get('streams', [])
    kind = 'video' if mime.startswith('video/') else 'audio'
    if not any(s.get('codec_type') == kind for s in streams):
        raise ValueError('artifact has no expected media stream')
    if float(data.get('format', {}).get('duration', 0)) <= 0:
        raise ValueError('artifact has no positive duration')
    expected = expected or {}
    if expected:
        video = next(s for s in streams if s.get('codec_type') == 'video')
        for key in ('width', 'height'):
            if video[key] != expected[key]:
                raise ValueError('artifact dimensions differ from requested workflow')
        if int(video.get('nb_read_frames', 0)) != expected['frames']:
            raise ValueError('artifact frame count differs from requested workflow')
        if expected.get('audio') and not any(s.get('codec_type') == 'audio' for s in streams):
            raise ValueError('required generated audio is missing')
        if abs(float(data['format']['duration'])-expected['frames']/expected['fps']) > 0.15:
            raise ValueError('artifact duration differs from requested workflow')
    subprocess.run(['ffmpeg', '-v', 'error', '-xerror', '-i', str(path), '-f', 'null', '-'],
                   capture_output=True, check=True, timeout=120)
    return data


class ModalTransport:
    def __init__(self):
        import modal
        self.modal = modal
        self.function = modal.Function.from_name(APP, 'render', environment_name=ENV)
        self.volume = modal.Volume.from_name(APP + '-jobs', environment_name=ENV)
        self.state = modal.Dict.from_name(APP + '-state', environment_name=ENV, create_if_missing=True)

    def stage(self, job, request):
        path = job.work_dir / 'request.json'
        atomic_json(path, request)
        with self.volume.batch_upload() as batch:
            for name in job.inputs:
                batch.put_file(job.input_path(name), f'/{job.id}/inputs/{name}')
            batch.put_file(path, f'/{job.id}/request.json')

    def spawn(self, job_id, gpu=None):
        watchdog = self.modal.Function.from_name(APP, 'watch_job', environment_name=ENV)
        watchdog.spawn(job_id, time.time()+1200)
        armed_by = time.monotonic()+45
        while time.monotonic() < armed_by:
            if self.state.get('watch:' + job_id, {}).get('armed'):
                break
            time.sleep(1)
        else:
            raise Uncertain('CPU watchdog did not arm; GPU invocation was not submitted')
        # A card other than the deployed one: Modal's per-call override (its own pool; no redeploy, no idle wait).
        function = self.function.with_options(gpu=gpu) if gpu else self.function
        call_id = function.spawn(job_id).object_id
        self.state['call:' + job_id] = call_id
        return call_id

    def poll(self, call_id):
        try:
            return self.modal.FunctionCall.from_id(call_id).get(timeout=0)
        except self.modal.exception.FunctionTimeoutError:
            raise TaskFailed('Modal server-side render timeout') from None
        except (TimeoutError, self.modal.exception.TimeoutError):
            return None
        except (self.modal.exception.RemoteError, self.modal.exception.ExecutionError):
            raise TaskFailed('Modal render failed; see redacted remote state') from None
        except Exception as exc:
            if isinstance(exc, RuntimeError) and str(exc) == 'render failed; inspect the project job manifest':
                raise TaskFailed('Modal render failed; see redacted remote state') from None
            # User exceptions are re-raised with their original Python type by Modal.
            # Only classify as failed after metadata confirms a terminal failure.
            graph = self.modal.FunctionCall.from_id(call_id).get_call_graph()
            if graph and all(x.status.name in ('FAILURE', 'INIT_FAILURE', 'TIMEOUT') for x in graph):
                raise TaskFailed('Modal render failed; see redacted remote state') from None
            raise

    def progress(self, job_id):
        try:
            return self.state.get(job_id, {})
        except Exception:
            return {'phase': 'Modal status temporarily unavailable'}

    def cancel_and_confirm(self, call_id):
        call = self.modal.FunctionCall.from_id(call_id)
        call.cancel(terminate_containers=True)
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            graph = call.get_call_graph()
            if graph and all(x.status.name in ('TERMINATED', 'SUCCESS', 'FAILURE', 'INIT_FAILURE', 'TIMEOUT') for x in graph):
                return
            time.sleep(2)
        raise Uncertain('Modal has not confirmed termination')

    def download(self, job_id, remote, dest):
        remote = relative_path(remote)
        dest.parent.mkdir(parents=True, exist_ok=True)
        partial = dest.with_suffix(dest.suffix + '.partial')
        with partial.open('wb') as f:
            for chunk in self.volume.read_file(f'/{job_id}/{remote}'):
                f.write(chunk)
            f.flush()
            os.fsync(f.fileno())
        os.replace(partial, dest)

    def mark_retrieved(self, job_id):
        import io
        payload = json.dumps({'retrieved_at': time.time()}).encode()
        with self.volume.batch_upload(force=True) as batch:
            batch.put_file(io.BytesIO(payload), f'/{job_id}/retrieved.json')
        self.state['retrieved:' + job_id] = time.time()

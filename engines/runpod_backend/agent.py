"""The agent inside a runpod-render pod: takes files and Blender jobs from the queue's RunPod engine over HTTPS.

Runs as the image's command (docker/runpod-blender/Dockerfile). Standard library only. It listens on
0.0.0.0:8765, which RunPod serves at https://<pod id>-8765.proxy.runpod.net. That address is public, so every
request needs `Authorization: Bearer <MQ_AGENT_TOKEN>`, a random token the engine sets when it creates the pod.

    GET    /health                  {"ok", "gpu", "blender", "device", "busy"}
    HEAD   /blobs/<sha256>          200 when the file is here, 404 when not
    PUT    /blobs/<sha256>          store a file; refused unless its SHA-256 matches
    POST   /jobs                    {"id", "scene", "script", "assets": {name: sha256}, "frames": [...], "args": {...}}
    GET    /jobs/<id>               {"state", "returncode", "done", "total", "log", "files": [{"path","bytes","sha256"}]}
    GET    /jobs/<id>/files/<path>  one output file
    DELETE /jobs/<id>               stop the job (if running) and delete its folder

A job runs `blender -b --factory-startup <scene> --python-exit-code 1 --python <script> -- <job JSON>`, where the
job JSON is the caller's args plus {"out_dir", "frames", "device", "assets_dir"}. Scene, script and assets sit
together in the job folder under their given names, so a scene's `//` relative paths find the assets.
One job at a time: the pod has one GPU.

The proxy cuts a request that sends nothing for 100 seconds, so a job runs in the background and is polled.
If no authenticated request arrives for MQ_AGENT_IDLE seconds (default 1200), the agent asks RunPod to delete
this pod (`runpodctl remove pod $RUNPOD_POD_ID`, when the image has runpodctl and a pod key), then exits.
The engine on the Mac also deletes pods it no longer uses; this is the backstop if the Mac goes away.
"""
import hashlib
import hmac
import json
import os
import re
import shutil
import signal
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote

PORT = 8765
ROOT = Path(os.environ.get('MQ_AGENT_ROOT', '/work'))
BLENDER = os.environ.get('MQ_BLENDER', '/opt/blender/blender')
TOKEN = os.environ.get('MQ_AGENT_TOKEN', '')
IDLE = float(os.environ.get('MQ_AGENT_IDLE', '1200'))
SHA = re.compile(r'[0-9a-f]{64}')
JOB_ID = re.compile(r'[A-Za-z0-9_.:-]{1,120}')
NAME = re.compile(r'[A-Za-z0-9_][A-Za-z0-9 ._+-]{0,120}')
RESERVED = {'scene.blend', 'job.json', 'out'}


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for block in iter(lambda: f.read(1 << 20), b''):
            h.update(block)
    return h.hexdigest()


def device():
    """OPTIX when the driver gave the container its OptiX library, else CUDA."""
    try:
        out = subprocess.run(['ldconfig', '-p'], capture_output=True, text=True, timeout=20).stdout
    except (OSError, subprocess.SubprocessError):
        out = ''
    return 'OPTIX' if 'libnvoptix' in out else 'CUDA'


def gpu_name():
    try:
        return subprocess.run(['nvidia-smi', '--query-gpu=name,memory.total', '--format=csv,noheader'],
                              capture_output=True, text=True, timeout=20).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None


class Job:
    def __init__(self, spec, folder):
        self.id, self.spec, self.folder = spec['id'], spec, folder
        self.out = folder / 'out'
        self.state, self.returncode, self.proc = 'running', None, None
        self.log = []
        self.started, self.finished = time.time(), None

    def tail(self, lines=60):
        return '\n'.join(self.log[-lines:])

    def files(self):
        if not self.out.is_dir():
            return []
        return [{'path': p.relative_to(self.out).as_posix(), 'bytes': p.stat().st_size, 'sha256': sha256_file(p)}
                for p in sorted(self.out.rglob('*')) if p.is_file()]

    def run(self):
        dev = device()
        job = {**self.spec.get('args', {}), 'out_dir': str(self.out), 'frames': self.spec['frames'], 'device': dev,
               'assets_dir': str(self.folder)}
        argv = [BLENDER, '-b', '--factory-startup', str(self.folder / 'scene.blend'), '--python-exit-code', '1',
                '--python', str(self.folder / self.spec['script_name']), '--', json.dumps(job)]
        self.log.append(f'device {dev}; frames {self.spec["frames"][0]}..{self.spec["frames"][-1]} ({len(self.spec["frames"])})')
        try:
            self.proc = subprocess.Popen(argv, cwd=self.folder, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                         text=True, errors='replace', start_new_session=True)
            for line in self.proc.stdout:
                self.log.append(line.rstrip('\n'))
                if len(self.log) > 4000:
                    del self.log[:1000]
            self.returncode = self.proc.wait()
        except OSError as exc:
            self.log.append(f'could not start Blender: {exc}')
            self.returncode = -1
        if self.state == 'running':
            self.state = 'done' if self.returncode == 0 else 'failed'
        self.finished = time.time()

    def stop(self):
        self.state = 'cancelled'
        if self.proc and self.proc.poll() is None:
            try:
                os.killpg(self.proc.pid, signal.SIGKILL)
            except OSError:
                pass


class Agent:
    def __init__(self, root=ROOT, token=TOKEN):
        self.root, self.token = Path(root), token
        self.blobs = self.root / 'blobs'
        self.jobs_dir = self.root / 'jobs'
        self.blobs.mkdir(parents=True, exist_ok=True)
        self.jobs_dir.mkdir(parents=True, exist_ok=True)
        self.jobs = {}
        self.lock = threading.Lock()
        self.seen = time.time()

    def busy(self):
        return any(j.state == 'running' for j in self.jobs.values())

    def start(self, spec):
        if not isinstance(spec, dict) or not JOB_ID.fullmatch(str(spec.get('id', ''))):
            raise ValueError('job needs an id')
        frames = spec.get('frames')
        if not isinstance(frames, list) or not frames or not all(type(f) is int and f >= 0 for f in frames):
            raise ValueError('frames is a list of frame numbers')
        if not isinstance(spec.get('args', {}), dict):
            raise ValueError('args is an object')
        files = {'scene.blend': spec.get('scene')}
        script = spec.get('script_name', 'render.py')
        assets = dict(spec.get('assets') or {})
        for name in [script, *assets]:
            if not NAME.fullmatch(name) or name in RESERVED or name.startswith('.'):
                raise ValueError(f'file name {name!r} is not allowed')
        files[script] = spec.get('script')
        files.update(assets)
        for name, sha in files.items():
            if not isinstance(sha, str) or not SHA.fullmatch(sha) or not (self.blobs / sha).is_file():
                raise LookupError(f'{name}: file {sha} has not been uploaded')
        with self.lock:
            if spec['id'] in self.jobs:
                return self.jobs[spec['id']]
            if self.busy():
                raise RuntimeError('another job is running')
            folder = self.jobs_dir / spec['id']
            shutil.rmtree(folder, ignore_errors=True)
            folder.mkdir(parents=True)
            for name, sha in files.items():
                os.link(self.blobs / sha, folder / name)  # same disk; jobs never write their inputs back
            job = Job({**spec, 'script_name': script}, folder)
            self.jobs[spec['id']] = job
        threading.Thread(target=job.run, name=f'job-{spec["id"]}', daemon=True).start()
        return job

    def status(self, job):
        done = len(list(job.out.glob('*.exr'))) if job.out.is_dir() else 0
        body = {'id': job.id, 'state': job.state, 'returncode': job.returncode, 'done': done,
                'total': len(job.spec['frames']), 'log': job.tail(), 'started': job.started, 'finished': job.finished}
        if job.state == 'done':
            body['files'] = job.files()
        return body

    def remove(self, job_id):
        with self.lock:
            job = self.jobs.pop(job_id, None)
        if job:
            job.stop()
            shutil.rmtree(job.folder, ignore_errors=True)
        return job is not None

    def watchdog(self, stop):
        while not stop.wait(30):
            if not self.busy() and time.time() - self.seen > IDLE:
                print(f'no requests for {IDLE:.0f} s: deleting this pod', flush=True)
                pod = os.environ.get('RUNPOD_POD_ID')
                if pod and shutil.which('runpodctl'):
                    subprocess.run(['runpodctl', 'remove', 'pod', pod], timeout=60)
                os._exit(0)


def handler(agent):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'

        def log_message(self, fmt, *args):
            print(f'{self.command} {self.path.split("?")[0]} {args[1] if len(args) > 1 else ""}', flush=True)

        def parts(self, limit=-1):
            return [unquote(p) for p in self.path.split('?')[0].strip('/').split('/', limit)]

        def send(self, code, body=None):
            data = b'' if body is None else json.dumps(body).encode()
            self.send_response(code)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            if self.command != 'HEAD':
                self.wfile.write(data)

        def authorized(self):
            given = self.headers.get('Authorization', '')
            ok = bool(agent.token) and hmac.compare_digest(given.encode(), f'Bearer {agent.token}'.encode())
            if ok:
                agent.seen = time.time()
            else:
                self.send(401, {'error': 'unauthorized'})
            return ok

        def body_json(self):
            n = int(self.headers.get('Content-Length') or 0)
            if n > 1 << 20:
                raise ValueError('request too large')
            return json.loads(self.rfile.read(n) or b'{}')

        def do_GET(self):
            if not self.authorized():
                return
            parts = self.parts(3)
            if parts == ['health']:
                return self.send(200, {'ok': True, 'gpu': gpu_name(), 'device': device(), 'busy': agent.busy(),
                                       'blender': Path(BLENDER).is_file()})
            if len(parts) >= 2 and parts[0] == 'jobs' and parts[1] in agent.jobs:
                job = agent.jobs[parts[1]]
                if len(parts) == 2:
                    return self.send(200, agent.status(job))
                if len(parts) == 4 and parts[2] == 'files' and job.state == 'done':
                    path = (job.out / parts[3]).resolve()
                    if job.out.resolve() in path.parents and path.is_file():
                        return self.file(path)
            self.send(404, {'error': 'not found'})

        def file(self, path):
            self.send_response(200)
            self.send_header('Content-Type', 'application/octet-stream')
            self.send_header('Content-Length', str(path.stat().st_size))
            self.end_headers()
            with path.open('rb') as f:
                shutil.copyfileobj(f, self.wfile, 1 << 20)

        def do_HEAD(self):
            if not self.authorized():
                return
            parts = self.parts()
            ok = len(parts) == 2 and parts[0] == 'blobs' and SHA.fullmatch(parts[1]) and (agent.blobs / parts[1]).is_file()
            self.send(200 if ok else 404)

        def do_PUT(self):
            if not self.authorized():
                return
            parts = self.parts()
            if len(parts) != 2 or parts[0] != 'blobs' or not SHA.fullmatch(parts[1]):
                return self.send(404, {'error': 'not found'})
            n = int(self.headers.get('Content-Length') or -1)
            if n < 0:
                return self.send(411, {'error': 'Content-Length required'})
            tmp = agent.blobs / f'.{parts[1]}.{threading.get_ident()}.partial'
            h = hashlib.sha256()
            with tmp.open('wb') as f:
                left = n
                while left:
                    block = self.rfile.read(min(left, 1 << 20))
                    if not block:
                        break
                    h.update(block)
                    f.write(block)
                    left -= len(block)
            if left or h.hexdigest() != parts[1]:
                tmp.unlink(missing_ok=True)
                self.close_connection = True
                return self.send(400, {'error': 'content does not match its SHA-256 or was cut short'})
            os.replace(tmp, agent.blobs / parts[1])
            self.send(201, {'sha256': parts[1], 'bytes': n})

        def do_POST(self):
            if not self.authorized():
                return
            if self.parts() != ['jobs']:
                return self.send(404, {'error': 'not found'})
            try:
                job = agent.start(self.body_json())
            except LookupError as exc:
                return self.send(409, {'error': str(exc)})
            except RuntimeError as exc:
                return self.send(423, {'error': str(exc)})
            except (ValueError, TypeError) as exc:
                return self.send(400, {'error': str(exc)})
            self.send(202, agent.status(job))

        def do_DELETE(self):
            if not self.authorized():
                return
            parts = self.parts()
            if len(parts) == 2 and parts[0] == 'jobs':
                return self.send(200 if agent.remove(parts[1]) else 404, {})
            self.send(404, {'error': 'not found'})
    return Handler


def main():
    if len(TOKEN) < 32:
        raise SystemExit('MQ_AGENT_TOKEN missing or too short')
    agent = Agent()
    stop = threading.Event()
    threading.Thread(target=agent.watchdog, args=(stop,), daemon=True).start()
    server = ThreadingHTTPServer(('0.0.0.0', PORT), handler(agent))
    print(f'agent listening on {PORT}; gpu {gpu_name()}; device {device()}', flush=True)
    try:
        server.serve_forever()
    finally:
        stop.set()


if __name__ == '__main__':
    main()

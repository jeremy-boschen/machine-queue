"""The pods this engine rents: start one per job slot, keep it warm for the next chunk, delete it when idle.

Every pod is named mq-runpod-<id> and recorded in <state-dir>/pods.json (with its agent token) as soon as
RunPod answers the create. The engine only ever deletes pods in that record. A pod with the mq-runpod- name
that is not in it (the engine stopped between create and record) is reported in status.json and the log as a
stray for the operator, never deleted by guesswork.
"""
import json
import secrets
import threading
import time
import uuid
from pathlib import Path

from mq_engine import Cancelled, TaskFailed
from engines.modal_backend.core import atomic_json
from .api import Agent, ApiError

PREFIX = 'mq-runpod-'
PORT = 8765
GONE = {'EXITED', 'ERROR', 'TERMINATED'}


class Pods:
    def __init__(self, api, state_dir, image, registry=None, keep_warm=180, start_timeout=1200, disk_gb=50,
                 agent=Agent, sleep=time.sleep, clock=time.time):
        self.api, self.image, self.registry = api, image, registry
        self.keep_warm, self.start_timeout, self.disk_gb = keep_warm, start_timeout, disk_gb
        self.agent_cls, self.sleep, self.clock = agent, sleep, clock
        self.path = Path(state_dir) / 'pods.json'
        self.lock = threading.Lock()
        self.pods = json.loads(self.path.read_text()) if self.path.exists() else {}
        self.strays = []
        for p in self.pods.values():   # after a restart nothing is mid-job until recovery claims it
            p['busy'], p['last_used'] = False, self.clock()
        self.save()

    def save(self):
        atomic_json(self.path, self.pods)

    def agent(self, pod_id):
        p = self.pods[pod_id]
        return self.agent_cls(f'https://{pod_id}-{PORT}.proxy.runpod.net', p['token'])

    def public(self):
        """The record without agent tokens, for status files."""
        return {pid: {k: v for k, v in p.items() if k != 'token'} for pid, p in self.pods.items()}

    # -- renting ---------------------------------------------------------

    def acquire(self, gpu, cloud, check=lambda: None, progress=lambda _: None):
        """A ready pod of this card and cloud for one job: a warm one, or a new one. Returns its id."""
        while True:
            with self.lock:
                pid = next((pid for pid, p in self.pods.items() if not p['busy'] and p['ready']
                            and (p['gpu'], p['cloud'], p['image']) == (gpu, cloud, self.image)), None)
                if pid is None:
                    break
                self.pods[pid]['busy'] = True
                self.save()
            try:   # a warm pod whose agent died (or a pod from before a restart) is dropped, not used
                if self.agent(pid).health().get('ok'):
                    return pid
            except (ApiError, OSError):
                pass
            self.delete(pid)
        pid = self.create(gpu, cloud)
        try:
            self.wait_ready(pid, check, progress)
        except BaseException:
            self.delete(pid)
            raise
        return pid

    def create(self, gpu, cloud):
        token = secrets.token_urlsafe(32)
        body = {'name': PREFIX + uuid.uuid4().hex[:10], 'image': self.image, 'cloud': cloud,
                'gpu': {'id': gpu, 'count': 1}, 'ports': [f'{PORT}/http'], 'disk': self.disk_gb,
                'env': {'MQ_AGENT_TOKEN': token}}
        if self.registry:
            body['registry'] = self.registry
        try:
            pod = self.api.create_pod(body)
        except ApiError as exc:
            if exc.status in (400, 404, 422):
                raise TaskFailed(f'RunPod could not rent a {gpu} on {cloud} cloud right now: {exc.detail}') from None
            raise
        with self.lock:
            self.pods[pod['id']] = {'name': body['name'], 'gpu': gpu, 'cloud': cloud, 'image': self.image,
                                    'token': token, 'created': self.clock(), 'last_used': self.clock(),
                                    'busy': True, 'ready': False, 'cost_per_hr': pod.get('cost'),
                                    'data_center': pod.get('dataCenterId')}
            self.save()
        return pod['id']

    def wait_ready(self, pid, check, progress):
        """Until RunPod says RUNNING and the agent answers; image download time counts here."""
        deadline = self.clock() + self.start_timeout
        status, last = None, None
        while self.clock() < deadline:
            check()
            try:
                pod = self.api.pod(pid)
            except ApiError as exc:
                if exc.status == 404:
                    raise TaskFailed('RunPod deleted the pod while it was starting') from None
                raise
            status = pod.get('status')
            if status in GONE:
                raise TaskFailed(f'pod {pid} stopped while starting ({status})')
            with self.lock:
                self.pods[pid].update(cost_per_hr=pod.get('cost'), data_center=pod.get('dataCenterId'))
            if status == 'RUNNING':
                try:
                    health = self.agent(pid).health()
                    if health.get('ok') and health.get('blender'):
                        with self.lock:
                            self.pods[pid].update(ready=True, gpu_seen=health.get('gpu'), device=health.get('device'))
                            self.save()
                        progress(f'Pod ready: {health.get("gpu")} in {pod.get("dataCenterId")}')
                        return
                    if not health.get('blender'):
                        raise TaskFailed('the pod image has no Blender')
                except (ApiError, OSError):
                    pass   # the proxy answers 502/404 until the agent listens
            if status != last:
                progress(f'Starting pod {pid}: {status}')
                last = status
            self.sleep(5)
        raise TaskFailed(f'pod {pid} was not ready after {self.start_timeout} s (last status {status})')

    def claim(self, pid):
        """Recovery: take a recorded pod for the job that was using it."""
        with self.lock:
            p = self.pods.get(pid)
            if not p or p['busy']:
                return False
            p['busy'] = True
            self.save()
            return True

    def release(self, pid, healthy=True):
        if not healthy:
            return self.delete(pid)
        with self.lock:
            if pid in self.pods:
                self.pods[pid].update(busy=False, last_used=self.clock())
                self.save()

    def delete(self, pid, only_idle=False):
        if only_idle:
            with self.lock:   # a job may have taken it since the caller looked
                if pid not in self.pods or self.pods[pid]['busy']:
                    return
                self.pods[pid]['busy'] = True
        self.api.delete_pod(pid)
        with self.lock:
            self.pods.pop(pid, None)
            self.save()

    # -- housekeeping ----------------------------------------------------

    def reap(self):
        """Delete pods idle past keep_warm, and records of pods RunPod has stopped or removed."""
        live = {p['id']: p for p in self.api.pods()}
        now = self.clock()
        for pid, p in list(self.pods.items()):
            remote = live.get(pid)
            if remote is None and not p['busy']:
                with self.lock:
                    self.pods.pop(pid, None)
                    self.save()
            elif not p['busy'] and (now - p['last_used'] > self.keep_warm or (remote or {}).get('status') in GONE):
                self.delete(pid, only_idle=True)
        self.strays = sorted(pid for pid, p in live.items()
                             if p.get('name', '').startswith(PREFIX) and pid not in self.pods)
        return self.strays

    def shutdown(self):
        """Delete every idle pod (engine stopping); a busy one belongs to a job that recovery may resume."""
        for pid, p in list(self.pods.items()):
            if not p['busy']:
                try:
                    self.delete(pid, only_idle=True)
                except (ApiError, OSError) as exc:
                    print(f'could not delete pod {pid} at shutdown: {exc}', flush=True)


def poll(agent, job_id, check, progress, interval=5, sleep=time.sleep):
    """Follow an agent job to its end; a cancelled queue job stops it. Returns the agent's final status."""
    while True:
        try:
            check()
        except Cancelled:
            agent.remove(job_id)
            raise
        st = agent.status(job_id)
        if st['state'] != 'running':
            return st
        progress(st)
        sleep(interval)

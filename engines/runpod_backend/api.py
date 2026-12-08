"""RunPod's REST v2 API (https://api.runpod.io/v2) and a pod agent's HTTPS API, standard library only.

The key comes from RUNPOD_API_KEY in the environment, or else from the `RUNPOD_API_KEY=...` line of a key file
(default ~/.secrets.env, the operator's). It is never written to a file, a log or a job result.
"""
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request

BASE = 'https://api.runpod.io/v2'


class ApiError(Exception):
    def __init__(self, status, detail):
        super().__init__(f'{status}: {detail}')
        self.status, self.detail = status, detail


def _call(url, method, headers, body=None, data=None, timeout=60):
    if body is not None:
        data = json.dumps(body).encode()
        headers = {**headers, 'Content-Type': 'application/json'}
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode(errors='replace')
        try:
            detail = json.loads(raw)
            detail = detail.get('detail') or detail.get('error') or detail.get('title') or raw
        except ValueError:
            detail = raw[:500]
        raise ApiError(exc.code, detail) from None


def read_key(path='~/.secrets.env'):
    """RUNPOD_API_KEY from the environment or from a shell-style `[export ]NAME="value"` line in path."""
    if os.environ.get('RUNPOD_API_KEY'):
        return os.environ['RUNPOD_API_KEY']
    try:
        lines = open(os.path.expanduser(path), encoding='utf-8').read().splitlines()
    except OSError:
        return ''
    for line in lines:
        name, _, value = line.strip().removeprefix('export ').partition('=')
        if name.strip() == 'RUNPOD_API_KEY':
            return value.strip().strip('"\'')
    return ''


class RunPod:
    def __init__(self, key=None, base=BASE, key_file='~/.secrets.env'):
        self.key = key or read_key(key_file)
        if not self.key:
            raise RuntimeError(f'no RUNPOD_API_KEY in the environment or in {key_file}')
        self.base = base

    def call(self, method, path, body=None, query=None, timeout=60):
        url = self.base + path + ('?' + urllib.parse.urlencode(query) if query else '')
        for attempt in range(4):
            try:
                return _call(url, method, {'Authorization': f'Bearer {self.key}'}, body, timeout=timeout)
            except ApiError as exc:
                if exc.status != 429 or attempt == 3:
                    raise
                time.sleep(2 ** attempt * 2)

    def pods(self):
        out, cursor = [], None
        while True:
            page = self.call('GET', '/pods', query={'cursor': cursor} if cursor else None)
            out += page.get('pods', [])
            cursor = (page.get('pagination') or {}).get('nextCursor')
            if not cursor:
                return out

    def pod(self, pod_id):
        return self.call('GET', f'/pods/{pod_id}')

    def create_pod(self, body):
        return self.call('POST', '/pods', body, timeout=120)

    def delete_pod(self, pod_id):
        try:
            self.call('DELETE', f'/pods/{pod_id}')
        except ApiError as exc:
            if exc.status != 404:
                raise

    def month_spend(self):
        """This UTC month's total spend on the whole account, in dollars, from RunPod's billing API."""
        r = self.call('GET', '/billing', query={'bucketSize': 'month', 'lastN': 1})
        return float(r['metadata']['totals']['totalAmount']), r['metadata']['query']


class Agent:
    """The agent inside one pod (agent.py), reached through RunPod's HTTPS proxy."""

    def __init__(self, url, token):
        self.url, self.headers = url.rstrip('/'), {'Authorization': f'Bearer {token}'}

    def call(self, method, path, body=None, timeout=60):
        return _call(self.url + path, method, self.headers, body, timeout=timeout)

    def health(self):
        return self.call('GET', '/health', timeout=20)

    def has(self, sha):
        req = urllib.request.Request(f'{self.url}/blobs/{sha}', method='HEAD', headers=self.headers)
        try:
            with urllib.request.urlopen(req, timeout=30):
                return True
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return False
            raise ApiError(exc.code, 'blob check failed') from None

    def put(self, sha, path):
        size = os.path.getsize(path)
        with open(path, 'rb') as f:
            req = urllib.request.Request(f'{self.url}/blobs/{sha}', data=f, method='PUT',
                                         headers={**self.headers, 'Content-Length': str(size),
                                                  'Content-Type': 'application/octet-stream'})
            try:
                with urllib.request.urlopen(req, timeout=600) as r:
                    r.read()
            except urllib.error.HTTPError as exc:
                raise ApiError(exc.code, exc.read().decode(errors='replace')[:300]) from None

    def start(self, spec):
        return self.call('POST', '/jobs', spec)

    def status(self, job_id):
        return self.call('GET', f'/jobs/{urllib.parse.quote(job_id, safe="")}')

    def remove(self, job_id):
        try:
            self.call('DELETE', f'/jobs/{urllib.parse.quote(job_id, safe="")}')
        except ApiError as exc:
            if exc.status != 404:
                raise

    def fetch(self, job_id, rel, dest):
        quoted = '/'.join(urllib.parse.quote(p) for p in rel.split('/'))
        req = urllib.request.Request(f'{self.url}/jobs/{urllib.parse.quote(job_id, safe="")}/files/{quoted}',
                                     headers=self.headers)
        tmp = dest.with_name(dest.name + '.partial')
        dest.parent.mkdir(parents=True, exist_ok=True)
        try:
            with urllib.request.urlopen(req, timeout=300) as r, tmp.open('wb') as f:
                while block := r.read(1 << 20):
                    f.write(block)
        except urllib.error.HTTPError as exc:
            raise ApiError(exc.code, 'file download failed') from None
        os.replace(tmp, dest)

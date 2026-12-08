"""Coordinator HTTP client using only the standard library."""
import hashlib
import json
import os
import urllib.error
import urllib.request
from pathlib import Path


class CoordinatorError(Exception):
    def __init__(self, status, detail):
        super().__init__(f"{status}: {detail}")
        self.status = status
        self.detail = detail


class LeaseLost(CoordinatorError):
    """The coordinator no longer recognises this lease (reconciled, or never ours). Stop reporting."""


class Client:
    def __init__(self, server, token, timeout=30):
        self.server = server.rstrip("/")
        self.token = token
        self.timeout = timeout
        # Loopback/LAN coordinator: never route through a proxy from the environment.
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def _request(self, method, path, body=None, data=None, headers=None, timeout=None):
        hdrs = {"Authorization": "Bearer " + self.token, **(headers or {})}
        if body is not None:
            data = json.dumps(body).encode()
            hdrs["Content-Type"] = "application/json"
        req = urllib.request.Request(self.server + path, data=data, method=method, headers=hdrs)
        try:
            return self.opener.open(req, timeout=timeout or self.timeout)
        except urllib.error.HTTPError as exc:
            try:
                detail = json.loads(exc.read() or b"{}").get("detail", exc.reason)
            except ValueError:
                detail = exc.reason
            if exc.code == 409 and "lease" in str(detail):
                raise LeaseLost(exc.code, detail) from None
            raise CoordinatorError(exc.code, detail) from None

    def call(self, method, path, body=None, timeout=None):
        with self._request(method, path, body=body, timeout=timeout) as r:
            raw = r.read()
            return json.loads(raw) if raw else None

    # engine endpoints
    def register(self, registration):
        return self.call("POST", "/api/engine/register", registration)

    def claim(self, wait):
        return self.call("POST", f"/api/engine/claim?wait={wait}", timeout=wait + 30)

    def heartbeat(self, pids=None, released=None):
        """{jobs: {id: state}, release: {for, by, at, token, next_stack} or None}; released is {token, ok, detail} answering that exact request."""
        body = {"pids": pids}
        if released is not None:
            body["released"] = released
        return self.call("POST", "/api/engine/heartbeat", body)

    def progress(self, jid, lease, progress, log=None):
        return self.call("POST", f"/api/engine/jobs/{jid}/progress", {"lease": lease, "progress": progress, "log": log})

    def finish(self, jid, lease, state, result, log=""):
        return self.call("POST", f"/api/engine/jobs/{jid}/finish", {"lease": lease, "state": state, "result": result, "log": log[-65536:]})

    # blobs
    def upload(self, source, pool=None):
        """Upload bytes or a file path; returns the blob reference. pool (through a gateway) picks its host."""
        if isinstance(source, (bytes, bytearray)):
            data, size = bytes(source), len(source)
            stream = None
        else:
            path = Path(source)
            size = path.stat().st_size
            stream = data = path.open("rb")
        try:
            with self._request("POST", "/api/blobs" + (f"?pool={pool}" if pool else ""), data=data, timeout=max(self.timeout, 600),
                               headers={"Content-Type": "application/octet-stream", "Content-Length": str(size)}) as r:
                return json.loads(r.read())["blob"]
        finally:
            if stream:
                stream.close()

    def download(self, ref, dest, pool=None):
        """Stream a blob to dest and verify its SHA-256. pool (through a gateway) picks its host."""
        dest = Path(dest)
        tmp = dest.with_name(dest.name + ".part")
        digest = hashlib.sha256()
        with self._request("GET", "/api/blobs/" + ref + (f"?pool={pool}" if pool else ""), timeout=max(self.timeout, 600)) as r, tmp.open("wb") as f:
            while chunk := r.read(1024 * 1024):
                digest.update(chunk)
                f.write(chunk)
        if "sha256:" + digest.hexdigest() != ref:
            tmp.unlink(missing_ok=True)
            raise CoordinatorError(0, f"downloaded blob does not match {ref}")
        os.replace(tmp, dest)
        return dest


def load_config(path=None):
    """Engine credential file written by `machine-queue enroll-engine`; MQ_ENGINE_CONFIG names it."""
    path = Path(path or os.environ.get("MQ_ENGINE_CONFIG", ""))
    if not path.is_file():
        raise FileNotFoundError(f"engine config not found: {path!s}; set MQ_ENGINE_CONFIG")
    cfg = json.loads(path.read_text(encoding="utf-8"))
    for key in ("server", "token", "engine"):
        if not cfg.get(key):
            raise ValueError(f"engine config {path} is missing {key!r}")
    return cfg


__all__ = ["Client", "CoordinatorError", "LeaseLost", "load_config"]

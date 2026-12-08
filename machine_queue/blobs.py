"""Content-addressed artifact storage. Files are immutable and named by their SHA-256."""
import hashlib
import os
import re
import shutil
import uuid
from pathlib import Path

from .models import BLOB_REF


class BlobTooLarge(ValueError):
    pass


class BlobStore:
    def __init__(self, root, max_bytes):
        self.root = Path(root)
        self.max_bytes = max_bytes
        (self.root / "tmp").mkdir(parents=True, exist_ok=True)

    def path(self, ref):
        if not re.fullmatch(BLOB_REF, ref or ""):
            raise ValueError("invalid blob reference")
        digest = ref[7:]
        return self.root / digest[:2] / digest

    def writer(self):
        return _Writer(self)

    def exists(self, ref):
        return self.path(ref).is_file()

    def delete(self, ref):
        self.path(ref).unlink(missing_ok=True)

    def free_bytes(self):
        return shutil.disk_usage(self.root).free

    def read(self, ref, limit=None):
        with self.path(ref).open("rb") as f:
            return f.read() if limit is None else f.read(limit)


class _Writer:
    """Streams one upload to a temporary file, hashing as it goes; commit() publishes it."""

    def __init__(self, store):
        self.store = store
        self.tmp = store.root / "tmp" / (uuid.uuid4().hex + ".part")
        self.file = self.tmp.open("wb")
        self.hash = hashlib.sha256()
        self.size = 0

    def write(self, chunk):
        self.size += len(chunk)
        if self.size > self.store.max_bytes:
            raise BlobTooLarge(f"blob exceeds the {self.store.max_bytes}-byte limit")
        self.hash.update(chunk)
        self.file.write(chunk)

    def commit(self):
        self.file.close()
        ref = "sha256:" + self.hash.hexdigest()
        final = self.store.path(ref)
        final.parent.mkdir(parents=True, exist_ok=True)
        if final.is_file():
            self.tmp.unlink(missing_ok=True)
        else:
            os.replace(self.tmp, final)
        return ref, self.size

    def abort(self):
        self.file.close()
        self.tmp.unlink(missing_ok=True)

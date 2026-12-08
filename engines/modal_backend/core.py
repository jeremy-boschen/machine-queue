"""Provider-independent integrity, admission accounting and benchmark records."""
import hashlib
import json
import math
import os
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath


def relative_path(value):
    p = PurePosixPath(value)
    if not value or p.is_absolute() or '..' in p.parts or '\\' in value or ':' in value:
        raise ValueError('unsafe relative artifact path')
    return str(p)


def digest(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as f:
        for block in iter(lambda: f.read(8 * 1024 * 1024), b''):
            h.update(block)
    return h.hexdigest()


def atomic_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + '.partial')
    with tmp.open('w') as f:
        json.dump(value, f, sort_keys=True, allow_nan=False)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def verify(path, entry):
    if Path(path).stat().st_size != entry['bytes'] or digest(path) != entry['sha256']:
        raise ValueError('artifact integrity check failed')


# Monthly allowance for Modal work (the provider's own usage and spend limits govern).
ALLOWANCE = 75.00


class Ledger:
    """Admission against the allowance. Reservations stay recorded (idempotency, audit), but once Modal's
    billing API has given this month's figure (billing.py), admission uses the actual spend only.
    Without a figure it falls back to summing reservations. Credits never increase the allowance.
    """
    def __init__(self, path, allowance=10.0, margin=2.0):
        self.path = str(path)
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path, timeout=30)) as db:
            db.execute('CREATE TABLE IF NOT EXISTS entries (key TEXT PRIMARY KEY, dollars REAL NOT NULL, details TEXT NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS settlements (key TEXT PRIMARY KEY REFERENCES entries(key), dollars REAL NOT NULL, evidence TEXT NOT NULL)')
            db.commit()
        self.allowance, self.margin = allowance, margin

    def reserve(self, key, dollars, details):
        if not math.isfinite(dollars) or dollars <= 0:
            raise ValueError('reservation must be positive and finite')
        encoded = json.dumps(details, sort_keys=True)
        with closing(sqlite3.connect(self.path, timeout=30)) as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                old = db.execute('SELECT dollars, details FROM entries WHERE key=?', (key,)).fetchone()
                if old:
                    if old != (dollars, encoded):
                        raise ValueError('idempotency key reused with different exposure')
                    db.commit()
                    return False
                spent = self.actual()
                if spent is not None:
                    if spent >= self.allowance:
                        raise ValueError(f'allowance exhausted: Modal reports ${spent:.2f} spent this month of ${self.allowance:.2f}')
                else:
                    total = db.execute('SELECT COALESCE(SUM(COALESCE(s.dollars,e.dollars)),0) FROM entries e LEFT JOIN settlements s ON e.key=s.key').fetchone()[0]
                    if total + dollars > self.allowance - self.margin:
                        raise ValueError('gross allowance exhausted (no Modal billing figure yet; counting reservations)')
                db.execute('INSERT INTO entries VALUES (?, ?, ?)', (key, dollars, encoded))
                db.commit()
                return True
            except BaseException:
                db.rollback()
                raise


    def reconcile_stopped(self, key, upper_bound, evidence):
        """Retain a dollar hold refined only after a verified terminal operation.

        Original reservations remain immutable. This is a conservative rate-based
        upper bound, not provider billing and not a refund of uncertain work.
        """
        if not math.isfinite(upper_bound) or upper_bound <= 0:
            raise ValueError('positive finite upper bound required')
        if not evidence.get('stopped_verified') or not evidence.get('source') or not evidence.get('calculation'):
            raise ValueError('verified stopped state and rate calculation required')
        with closing(sqlite3.connect(self.path, timeout=30)) as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                old = db.execute('SELECT dollars FROM entries WHERE key=?', (key,)).fetchone()
                if old is None or upper_bound > old[0]:
                    raise ValueError('settlement cannot create or increase a reservation')
                value = (upper_bound, json.dumps(evidence, sort_keys=True))
                prior = db.execute('SELECT dollars,evidence FROM settlements WHERE key=?', (key,)).fetchone()
                if prior and prior != value:
                    raise ValueError('settlement already recorded; inspect before changing')
                db.execute('INSERT OR IGNORE INTO settlements VALUES (?,?,?)', (key, *value))
                db.commit()
            except BaseException:
                db.rollback()
                raise

    def actual(self):
        """This month's spend reported by Modal (billing.json beside the ledger), or None without a figure."""
        from .billing import actual
        return actual(Path(self.path).parent)

    def summary(self):
        spent = self.actual()
        if spent is not None:
            return {'allowance_usd': self.allowance, 'spent_usd': spent, 'available_usd': self.allowance - spent,
                    'basis': 'Modal billing API: metered cost this month'}
        with closing(sqlite3.connect(self.path, timeout=30)) as db:
            used = db.execute('SELECT COALESCE(SUM(COALESCE(s.dollars,e.dollars)),0) FROM entries e LEFT JOIN settlements s ON e.key=s.key').fetchone()[0]
        return {'allowance_usd': self.allowance, 'reserved_usd': used,
                'margin_usd': self.margin, 'available_usd': self.allowance-self.margin-used,
                'basis': 'no Modal billing figure yet: conservative reservations'}


def record(path, **fields):
    now = datetime.now(timezone.utc)
    from zoneinfo import ZoneInfo
    row = {'utc': now.isoformat(), 'day_new_york': now.astimezone(ZoneInfo('America/New_York')).date().isoformat(), **fields}
    with Path(path).open('a') as f:
        f.write(json.dumps(row, sort_keys=True, allow_nan=False) + '\n')
        f.flush()
        os.fsync(f.fileno())
    return row

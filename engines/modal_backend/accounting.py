"""Publish already reconciled terminal cost holds to the owning queue.

Local operator command only. This never reconciles remote execution or changes
an allowance: it consumes the ledger's existing stopped-state evidence.
"""
import argparse
import json
import math
import sqlite3
from contextlib import closing
from pathlib import Path


def sync_costs(store, ledger_path):
    with closing(sqlite3.connect(ledger_path)) as ledger:
        rows = ledger.execute('SELECT key,dollars,evidence FROM settlements').fetchall()
    updated = []
    with store.tx() as db:
        for key, dollars, encoded in rows:
            job = db.execute('SELECT * FROM jobs WHERE id=?', (key,)).fetchone()
            if not job or job['pool'] != 'modal-render' or job['engine'] != 'modal-render':
                continue
            if job['state'] not in ('succeeded', 'failed', 'cancelled'):
                continue  # Never free an active, uncertain or lost reservation.
            evidence = json.loads(encoded)
            if not evidence.get('stopped_verified') or not evidence.get('source') or not evidence.get('calculation'):
                raise ValueError('settlement lacks verified stopped-state evidence')
            cents = math.ceil(round(dollars * 100, 8))
            result = json.loads(job['result'] or '{}')
            receipt = {'basis': 'conservative stopped-operation bound, not provider invoice',
                       'cost_cents': cents, 'evidence': evidence}
            if result.get('cloud_cost_reconciliation') == receipt:
                continue
            if result.get('cloud_cost_reconciliation'):
                raise ValueError('queue has a different cost reconciliation; inspect before changing')
            result.update(cost_cents=cents, cloud_cost_reconciliation=receipt)
            db.execute('UPDATE jobs SET result=? WHERE id=?', (json.dumps(result), key))
            store.event(db, 'local-cloud-operator', 'cloud-cost-reconciled', key, receipt)
            updated.append(key)
    return updated


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--queue-data', type=Path, required=True)
    p.add_argument('--state-dir', type=Path, required=True)
    a = p.parse_args()
    from machine_queue.store import Store
    print(json.dumps({'updated': sync_costs(Store(a.queue_data/'queue.sqlite3'), a.state_dir/'budget.sqlite')}))


if __name__ == '__main__':
    main()

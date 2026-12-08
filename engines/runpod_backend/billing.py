"""Actual RunPod spend for this month, from RunPod's billing API (never an estimate).

    .venv/bin/python -m engines.runpod_backend.billing --queue-data data

Writes <queue-data>/billing/runpod-render.json ({"spent_cents", "month", "fetched", "source"}), which the
queue's pool budget admits against. The figure is the whole RunPod account's spend this UTC month: pods,
disks and anything else on the account, so work started outside the queue counts against the same budget.
"""
import argparse
import json
import time
from pathlib import Path

from engines.modal_backend.core import atomic_json
from .api import RunPod

POOL = 'runpod-render'


def refresh(queue_data, api=None):
    spent, query = (api or RunPod()).month_spend()
    month = query['startTime'][:7]
    figures = {'spent_cents': round(spent * 100), 'month': month, 'fetched': time.time(),
               'source': 'RunPod GET /v2/billing bucketSize=month'}
    if month != time.strftime('%Y-%m', time.gmtime()):
        raise ValueError(f'RunPod answered for {month}, not this month')
    atomic_json(Path(queue_data) / 'billing' / f'{POOL}.json', figures)
    return figures


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--queue-data', type=Path, default=Path('data'))
    print(json.dumps(refresh(ap.parse_args().queue_data), indent=1))


if __name__ == '__main__':
    main()

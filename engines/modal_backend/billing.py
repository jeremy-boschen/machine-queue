"""Actual Modal spend for this month, from Modal's billing API (real figures, not estimates).

    .venv-modal/bin/python -m engines.modal_backend.billing --state-dir data/modal --queue-data data

Writes <state-dir>/billing.json ({"spent_usd", "month", "fetched", "breakdown"}), which the Ledger admits
against, and <queue-data>/billing/modal-render.json ({"spent_cents", ...}), which the queue's pool budget uses.
The figure is Modal's metered cost for the whole workspace this month (before credits): what the work cost.
"""
import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from .core import atomic_json

POOL = 'modal-render'


def month_start():
    now = datetime.now(timezone.utc)
    return now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)


def fetch():
    """{"spent_usd", "billed_usd", "breakdown", "month", "fetched"} from Modal's workspace billing summary.

    Uses Modal's synchronous API: a private asyncio loop here would share Modal's client with the controller's
    own calls and stall them."""
    import modal
    s = modal.Workspace.from_context().billing.summary()
    return {'spent_usd': float(s.metered_cost), 'billed_usd': float(s.billed_cost),
            'breakdown': {k: float(v) for k, v in s.metered_cost_breakdown.items()},
            'month': s.start.strftime('%Y-%m'), 'fetched': time.time(), 'source': 'Modal Workspace.billing.summary'}


def refresh(state_dir, queue_data=None):
    figures = fetch()
    atomic_json(Path(state_dir) / 'billing.json', figures)
    if queue_data:
        atomic_json(Path(queue_data) / 'billing' / f'{POOL}.json',
                    {'spent_cents': round(figures['spent_usd'] * 100), 'month': figures['month'],
                     'fetched': figures['fetched'], 'source': figures['source']})
    return figures


def actual(state_dir):
    """This month's actual spend in dollars from the last fetch, or None when there is no figure for this month."""
    try:
        figures = json.loads((Path(state_dir) / 'billing.json').read_text())
    except (OSError, ValueError):
        return None
    return figures['spent_usd'] if figures.get('month') == month_start().strftime('%Y-%m') else None


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--state-dir', type=Path, default=Path('data/modal'))
    ap.add_argument('--queue-data', type=Path, default=Path('data'))
    a = ap.parse_args()
    print(json.dumps(refresh(a.state_dir, a.queue_data), indent=1))


if __name__ == '__main__':
    main()

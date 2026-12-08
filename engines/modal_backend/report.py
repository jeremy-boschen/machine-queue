"""Observed benchmark export and explicitly simulated sparse-day cost scenarios."""
import argparse
import csv
import json
import statistics
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo


def report(rows, rolling=False, day=None, now=None):
    now = now or datetime.now(timezone.utc)
    selected = []
    for r in rows:
        timestamp = datetime.fromisoformat(r['utc'])
        if rolling and not now - timedelta(hours=24) <= timestamp <= now:
            continue
        if day and timestamp.astimezone(ZoneInfo('America/New_York')).date().isoformat() != day:
            continue
        selected.append(r)
    elapsed = [r['review_ready']-r['local_submit'] for r in selected
               if r.get('local_submit') is not None and r.get('review_ready') is not None]
    artifact_elapsed = [r['artifact_verified_at']-r['local_submit'] for r in selected
                        if r.get('local_submit') is not None and r.get('artifact_verified_at') is not None]
    groups = {}
    for r in selected:
        m = r.get('measured', {})
        key = f"{m.get('gpu', r.get('gpu', 'unknown'))} / cold={m.get('cold', 'unknown')} / {r.get('fixture', 'unspecified')}"
        group = groups.setdefault(key, {'generation_seconds': [], 'artifact_seconds': []})
        gen = m.get('recipe', {}).get('gen_seconds', r.get('gen_seconds'))
        if gen is not None:
            group['generation_seconds'].append(gen)
        if r.get('artifact_verified_at') is not None and r.get('local_submit') is not None:
            group['artifact_seconds'].append(r['artifact_verified_at']-r['local_submit'])
    def stats(values):
        return {'n':len(values), 'min':min(values), 'median':statistics.median(values), 'max':max(values), 'p95':None} if values else None
    groups = {key: {field:stats(values) for field,values in group.items()} for key,group in groups.items()}
    return {'artifact_latency_seconds': ({'min': min(artifact_elapsed), 'median': statistics.median(artifact_elapsed),
            'max': max(artifact_elapsed)} if artifact_elapsed else None), 'samples': len(selected), 'latency_seconds': ({'min': min(elapsed), 'median': statistics.median(elapsed),
            'max': max(elapsed)} if elapsed else None), 'p95': None,
            'groups': groups,
            'provider_reported_usd': sum(r['provider_cost_usd'] for r in selected) if selected and all(
                r.get('provider_cost_usd') is not None for r in selected) else None}


def simulate(starts, durations, cold_seconds, tail, hourly_rate):
    """Union allocation intervals: overlapping warm windows are billed only once.

    Input timestamps are seconds from start of scenario, not observed billing.
    Cold startup delays jobs that arrive while the previous job is active.
    """
    intervals = []
    ready = 0
    for submitted, duration in sorted(zip(starts, durations)):
        start = max(submitted, ready)
        warm = bool(intervals and start <= intervals[-1][1])
        finish = start + duration + (0 if warm else cold_seconds)
        end = finish + tail
        if warm:
            intervals[-1][1] = end
        else:
            intervals.append([start, end])
        ready = finish
    seconds = sum(b-a for a, b in intervals)
    return {'basis': 'simulation, not a measurement', 'allocated_seconds': seconds,
            'estimated_compute_usd': seconds * hourly_rate / 3600}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('jsonl', type=Path); p.add_argument('--csv', type=Path)
    p.add_argument('--rolling-24h', action='store_true'); p.add_argument('--day')
    a = p.parse_args()
    rows = [json.loads(line) for line in a.jsonl.read_text().splitlines() if line.strip()]
    print(json.dumps(report(rows, a.rolling_24h, a.day), indent=2))
    if a.csv:
        with a.csv.open('w') as f:
            writer = csv.DictWriter(f, fieldnames=['utc', 'day_new_york', 'job_id', 'outcome', 'local_submit', 'artifact_verified_at', 'review_ready', 'provider_cost_usd'], extrasaction='ignore')
            writer.writeheader(); writer.writerows(rows)


if __name__ == '__main__':
    main()

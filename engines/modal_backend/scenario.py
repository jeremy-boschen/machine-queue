"""Explicit sparse-day projections; never submits compute or waits for approval."""
import argparse
import json
from pathlib import Path
from .report import simulate


def project(config):
    result = {}
    for mode in ('economy', 'interactive'):
        tail = config[mode+'_tail_seconds']
        durations = config['render_seconds']
        starts = config.get('starts_seconds')
        if 'approval_gaps_seconds' in config:
            gaps = config['approval_gaps_seconds']
            if len(gaps) != len(durations)-1:
                raise ValueError('one approval gap between each pair of jobs required')
            starts, finish = [0], durations[0]+config['cold_seconds']
            for gap, duration in zip(gaps, durations[1:]):
                starts.append(finish+gap)
                finish += gap+duration+(config['cold_seconds'] if gap>tail else 0)
        r = simulate(starts, durations, config['cold_seconds'], tail, config['hourly_compute_usd'])
        r['assumed_submission_seconds'] = starts
        r['estimated_storage_per_day_usd'] = config['storage_gib']*config['storage_gib_month_usd']/30
        r['estimated_egress_usd'] = len(starts)*config['egress_gib_per_job']*config['egress_gib_usd']
        r['estimated_total_day_usd'] = r['estimated_compute_usd']+r['estimated_storage_per_day_usd']+r['estimated_egress_usd']
        r['excludes'] = 'builds, failed work, CPU watchdog, exact provider allocation/teardown; not an invoice'
        result[mode] = r
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('config',type=Path);p.add_argument('--output',type=Path)
    a=p.parse_args();value=json.dumps(project(json.loads(a.config.read_text())),indent=2)+'\n'
    if a.output:a.output.write_text(value)
    print(value,end='')


if __name__=='__main__':main()

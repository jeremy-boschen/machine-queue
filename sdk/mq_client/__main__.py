"""mq: Machine Queue from the shell (scripts/mq runs this).

    mq status                                   pools, engines and active jobs on this machine's queue
    mq tools                                    the tools (task types) and where they run
    mq call TOOL [--file [NAME=]PATH]... [--field KEY=VALUE]... [--json PAYLOAD] [--pool POOL]
            [--out DIR] [--no-wait] [--timeout S] [--keep] [--purpose TEXT] [--not-before ISO-TIME]
    mq job ID [--wait]                          a job's state (as JSON)
    mq fetch ID [--out DIR]                     download its outputs, SHA-256 checked
    mq ack ID                                   let the queue delete its outputs
    mq cancel ID [--wait]

--field values are JSON when they parse (numbers, true/false, lists), else strings. --file without NAME is
the input "image". `mq call` waits, prints the text output (or the saved files), acknowledges, and exits
non-zero if the job did not succeed. Config: MQ_CLIENT_CONFIG, else this machine's queue and gateway.
"""
import argparse
import json
import sys
from pathlib import Path

import mq_client


def _value(text):
    try:
        return json.loads(text)
    except ValueError:
        return text


def _pairs(items, default_key=None):
    out = {}
    for item in items or []:
        key, sep, value = item.partition('=')
        if not sep:
            if default_key is None:
                raise SystemExit(f'expected KEY=VALUE, got {item!r}')
            key, value = default_key, item
        out[key] = value
    return out


def _progress(job):
    shown = job.get('progress') or {}
    if shown.get('message'):
        step = f" {shown['current']}/{shown['total']}" if shown.get('total') else ''
        print(f"  {job['state']}: {shown['message']}{step}", file=sys.stderr, flush=True)


def main(argv=None):
    ap = argparse.ArgumentParser(prog='mq', description=__doc__.split('\n\n')[0])
    sub = ap.add_subparsers(dest='command', required=True)
    sub.add_parser('status')
    sub.add_parser('tools')
    c = sub.add_parser('call')
    c.add_argument('tool')
    c.add_argument('--file', action='append', metavar='[NAME=]PATH')
    c.add_argument('--field', action='append', metavar='KEY=VALUE')
    c.add_argument('--json', help='the whole payload as JSON (fields are merged over it)')
    c.add_argument('--pool')
    c.add_argument('--out', help='save every output file here')
    c.add_argument('--no-wait', action='store_true')
    c.add_argument('--timeout', type=float)
    c.add_argument('--keep', action='store_true', help='do not acknowledge (outputs stay in the queue)')
    c.add_argument('--purpose', default='Called from the mq command line')
    c.add_argument('--name')
    c.add_argument('--not-before', help='do not start before this time: ISO-8601 with a UTC offset, e.g. 2000-01-01T14:45:00-05:00')
    j = sub.add_parser('job')
    j.add_argument('id')
    j.add_argument('--wait', action='store_true')
    f = sub.add_parser('fetch')
    f.add_argument('id')
    f.add_argument('--out', default='.')
    a = sub.add_parser('ack')
    a.add_argument('id')
    x = sub.add_parser('cancel')
    x.add_argument('id')
    x.add_argument('--wait', action='store_true')
    args = ap.parse_args(argv)
    q = mq_client.connect()

    if args.command == 'status':
        state = q.status()
        for pool in state['pools']:
            print(f"pool {pool['id']}: limits {pool['limits']} used {pool['used']}" + (' PAUSED' if pool['paused'] else ''))
        for engine in state['engines']:
            tasks = ', '.join(t['task'] for t in engine['tasks'])
            print(f"engine {engine['id']} ({engine['pool']}): {'online' if engine['online'] else 'offline'}, "
                  f"{engine['active']} active; {tasks}")
        active = [j for j in state['jobs'] if j['state'] not in mq_client.TERMINAL]
        for job in active:
            why = f" - {job['waiting']}" if job.get('waiting') else ''
            print(f"job {job['id']} {job['state']} {job.get('task') or job.get('name')}{why}")
        print(f"{len(active)} active job(s); dispatch {'paused' if state['paused'] else 'running'}")
    elif args.command == 'tools':
        for tool in q.tools():
            print(f"{tool['name']}: {(tool.get('description') or '').splitlines()[0][:160]}")
    elif args.command == 'call':
        payload = json.loads(args.json) if args.json else {}
        payload.update({k: _value(v) for k, v in _pairs(args.field).items()})
        files = {name: Path(path) for name, path in _pairs(args.file, default_key='image').items()}
        fields = {'pool': args.pool, 'purpose': args.purpose, 'name': args.name or f'mq call {args.tool}',
                  'not_before': args.not_before}
        if args.no_wait:
            job = q.submit(args.tool, payload, files=files, **fields)
            print(job['id'])
            return 0
        try:
            result = q.call(args.tool, payload, files=files, timeout=args.timeout, dest=args.out, keep=args.keep,
                            on_progress=_progress, **fields)
        except mq_client.JobFailed as failed:
            print(str(failed), file=sys.stderr)
            return 1
        print(f"job {result.id} succeeded", file=sys.stderr)
        for role, path in result.outputs.items():
            print(f"{role}: {path}", file=sys.stderr)
        if result.text is not None:
            print(result.text)
    elif args.command == 'job':
        job = q.wait(args.id, on_progress=_progress) if args.wait else q.job(args.id)
        print(json.dumps(job, indent=2))
        return 0 if job['state'] != 'failed' else 1
    elif args.command == 'fetch':
        for role, path in q.fetch(args.id, args.out).items():
            print(f"{role}: {path}")
    elif args.command == 'ack':
        q.ack(args.id)
    elif args.command == 'cancel':
        job = q.cancel(args.id, wait_seconds=3600 if args.wait else 0)
        print(job['state'])
    return 0


if __name__ == '__main__':
    sys.exit(main())

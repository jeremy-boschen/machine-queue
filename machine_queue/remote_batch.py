"""Bounded affinity for an explicitly opted-in, single-concurrency remote engine.

The coordinator still owns admission. This only orders already eligible work;
provider preparation and worker lifecycle remain the engine's responsibility.
"""
import json


def family(spec, policy):
    params = spec.get('ext', {}).get(policy['implementation'], {}).get('params', {})
    value = params.get('pipeline', policy['default_pipeline'])
    return json.dumps([spec['task'], value], sort_keys=True)


def order(db, rows, engine, policy, now):
    if not rows:
        return rows
    aged = [r for r in rows if now - r['created'] >= policy['max_wait_seconds']]
    if aged:
        first = min(aged, key=lambda r: (r['created'], r['id']))
    else:
        highest = max(r['priority'] for r in rows)
        peers = [r for r in rows if r['priority'] == highest]
        saved = db.execute('SELECT value FROM settings WHERE key=?', ('remote-batch:' + engine,)).fetchone()
        state = json.loads(saved[0]) if saved else {}
        warm = [r for r in peers if family(json.loads(r['spec']), policy) == state.get('family')]
        if warm and state.get('count', 0) < policy['max_jobs'] and now - state.get('started', 0) < policy['max_seconds']:
            first = warm[0]
        else:
            first = peers[0]
    return [first] + [r for r in rows if r['id'] != first['id']]


def started(db, engine, policy, spec, now):
    key = 'remote-batch:' + engine
    saved = db.execute('SELECT value FROM settings WHERE key=?', (key,)).fetchone()
    state = json.loads(saved[0]) if saved else {}
    current = family(spec, policy)
    if state.get('family') != current or state.get('count', 0) >= policy['max_jobs'] or now - state.get('started', 0) >= policy['max_seconds']:
        state = {'family': current, 'started': now, 'count': 0}
    state['count'] += 1
    db.execute('INSERT OR REPLACE INTO settings(key,value) VALUES (?,?)', (key, json.dumps(state)))

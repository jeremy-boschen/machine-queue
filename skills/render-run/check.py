#!/usr/bin/env python3
"""Frozen render contracts. A structural check is not approval or worker readiness."""
import argparse
import hashlib
import json
import math
from pathlib import Path
import re
import sys


class ContractError(ValueError):
    pass


def require(ok, message):
    if not ok:
        raise ContractError(message)


def pairs(items):
    out = {}
    for key, value in items:
        require(key not in out, f'duplicate JSON key: {key}')
        out[key] = value
    return out


def load(path):
    def reject(value):
        raise ContractError(f'nonfinite number: {value}')
    return json.loads(Path(path).read_text(), object_pairs_hook=pairs, parse_constant=reject)


def digest(value):
    data = json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False)
    return hashlib.sha256(data.encode('utf-8')).hexdigest()


def absolute(path):
    # Worker paths may be on another OS: POSIX root or a Windows drive path.
    return path.startswith('/') or re.match(r'^[A-Za-z]:[\\/]', path) is not None


def sha(value):
    return isinstance(value, str) and re.fullmatch('[0-9a-f]{64}', value) is not None


def keys(value, expected, where):
    require(isinstance(value, dict) and set(value) == set(expected),
            f"{where}: expected exactly {', '.join(expected)}")


def text(value, where):
    require(isinstance(value, str) and bool(value.strip()), f'{where}: nonempty string required')
    require(value.strip().lower() not in {'latest', 'auto', 'default', 'tbd', 'unknown'}
            and not value.startswith('REPLACE_'), f'{where}: unresolved value')


def seed_value(value):
    return type(value) is int and value >= 0


def clean(value):
    # Null is literal data, never an exemption. Backend-specific random/default
    # semantics must additionally be rejected by the pinned adapter.
    if isinstance(value, dict):
        require(all(isinstance(k, str) for k in value), 'JSON keys must be strings')
        for key, item in value.items():
            if 'seed' in key.lower():
                # Generic sentinel guard: -1, null, "random" and floats never seal.
                group = item.values() if isinstance(item, dict) else item if isinstance(item, list) else None
                require(seed_value(item) or (group is not None and bool(item) and all(seed_value(x) for x in group)),
                        f'{key}: concrete non-negative integer seed (or list/map of them) required')
            clean(item)
    elif isinstance(value, list):
        for item in value:
            clean(item)
    elif isinstance(value, float):
        require(math.isfinite(value), 'nonfinite number')
    else:
        require(value is None or type(value) in (str, int, bool), 'not JSON data')
    if isinstance(value, str):
        require(not value.startswith('REPLACE_'), 'unfinished template')


def validate(contract):
    keys(contract, ('schema_version', 'name', 'version', 'purpose', 'modalities',
                    'project_root', 'execution', 'verification'), 'contract')
    require(type(contract['schema_version']) is int and contract['schema_version'] == 2,
            'schema_version must be 2; migrate legacy recipes explicitly')
    require(type(contract['version']) is int and contract['version'] > 0, 'version must be positive integer')
    for key in ('name', 'purpose'):
        text(contract[key], key)
    require(isinstance(contract['project_root'], str), 'project_root must be a path')
    root = Path(contract['project_root'])
    require(root.is_absolute() and root.is_dir(), 'project_root must be an existing absolute directory')
    modes = contract['modalities']
    require(isinstance(modes, list) and bool(modes) and all(type(m) is str for m in modes)
            and set(modes) <= {'image', 'video', 'audio'} and len(modes) == len(set(modes)), 'invalid modalities')
    ex = contract['execution']
    keys(ex, ('spec', 'runtime', 'artifacts', 'adapter'), 'execution')
    spec = ex['spec']
    require(isinstance(spec, dict), 'spec must be an object')
    for key in ('pool', 'name', 'purpose'):
        text(spec.get(key), f'spec.{key}')
    require(type(spec.get('version')) is int, 'spec.version must be integer')
    if spec['version'] == 2:
        require(spec.get('kind') == 'task', 'v2 spec must use kind=task')
        text(spec.get('client_ref'), 'spec.client_ref')
        require('idempotency_key' not in spec, 'v2 uses client_ref; do not invent an idempotency_key field')
        for key in ('task', 'engine'):
            text(spec.get(key), f'spec.{key}')
        require(type(spec.get('revision')) is int and spec['revision'] > 0, 'pin task revision')
        require(isinstance(spec.get('payload'), dict) and bool(spec['payload']), 'nonempty payload required')
    elif spec['version'] == 1:
        text(spec.get('idempotency_key'), 'spec.idempotency_key')
        require(spec.get('kind') == 'comfy' and isinstance(spec.get('workflow'), dict)
                and bool(spec['workflow']), 'only v1 comfy or v2 task specs supported')
    else:
        raise ContractError('unsupported queue spec version')
    for key in ('timeout_seconds', 'output_timeout_seconds'):
        require(type(spec.get(key)) is int and spec[key] > 0, f'{key}: positive integer required')
    runtime = ex['runtime']
    keys(runtime, ('machine', 'hardware', 'software', 'determinism'), 'runtime')
    text(runtime['machine'], 'runtime.machine')
    for key in ('hardware', 'software', 'determinism'):
        require(isinstance(runtime[key], dict) and bool(runtime[key]), f'runtime.{key}: nonempty object required')
    for key, version in runtime['software'].items():
        text(version, f'software.{key}')
    artifacts = ex['artifacts']
    require(isinstance(artifacts, dict) and bool(artifacts), 'artifact inventory required')
    for name, item in artifacts.items():
        keys(item, ('role', 'path', 'sha256'), f'artifact {name}')
        require(item['role'] in ('adapter', 'input', 'model', 'tokenizer', 'vocoder', 'prompt',
                                 'workflow', 'code', 'config'), f'artifact {name}: unsupported role')
        require(isinstance(item['path'], str) and absolute(item['path']),
                f'artifact {name}: absolute worker path required (POSIX or Windows drive path)')
        require(sha(item['sha256']), f'artifact {name}: SHA-256 required')
    require(isinstance(ex['adapter'], str) and ex['adapter'] in artifacts
            and artifacts[ex['adapter']]['role'] == 'adapter', 'pinned adapter artifact required')
    verification = contract['verification']
    keys(verification, modes, 'verification')
    methods = {'image': 'decoded_pixels_exact', 'video': 'decoded_frames_and_timestamps_exact',
               'audio': 'decoded_pcm_exact'}
    for mode in modes:
        require(verification[mode] == methods[mode], f'{mode}: expected {methods[mode]}')
    clean(contract)
    return contract


def seal(contract):
    validate(contract)
    return {'contract': contract, 'sha256': digest(contract)}


def verify(bundle, expected):
    require(sha(expected), 'independently supplied expected SHA-256 required')
    keys(bundle, ('contract', 'sha256'), 'bundle')
    validate(bundle['contract'])
    require(bundle['sha256'] == expected == digest(bundle['contract']), 'contract hash mismatch')
    return bundle['contract']


def differences(a, b, path=''):
    # No float coercion or bool/int aliasing; list order is meaningful.
    if type(a) is not type(b):
        return [path or '/']
    if isinstance(a, dict):
        result = []
        for k in sorted(set(a) | set(b)):
            p = path + '/' + k.replace('~', '~0').replace('/', '~1')
            result += [p] if k not in a or k not in b else differences(a[k], b[k], p)
        return result
    if isinstance(a, list):
        if len(a) != len(b):
            return [path or '/']
        return [p for i, (x, y) in enumerate(zip(a, b)) for p in differences(x, y, path + '/' + str(i))]
    return [] if a == b else [path or '/']


def exact(a, b, where):
    diff = differences(a, b)
    require(not diff, f'{where} differs at: ' + ', '.join(diff))


def file_hash(path):
    h = hashlib.sha256()
    with open(path, 'rb') as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b''):
            h.update(block)
    return h.hexdigest()


def verify_local_artifacts(contract):
    for name, item in contract['execution']['artifacts'].items():
        require(file_hash(item['path']) == item['sha256'], f'artifact changed: {name}')


def output_path(contract, path):
    path = Path(path).resolve()
    require(path.is_relative_to(Path(contract['project_root']).resolve()), 'output must stay inside project_root')
    return path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    p = commands.add_parser('seal', help='validate and hash a draft; does not approve it')
    p.add_argument('draft'); p.add_argument('output')
    for name in ('verify', 'check'):
        p = commands.add_parser(name)
        p.add_argument('bundle'); p.add_argument('--sha256', required=True)
        if name == 'check':
            p.add_argument('job', help="the queue's accepted job spec (from get_job), unwrapped; "
                                      'never a file written from the lock')
        p.add_argument('--local-artifacts', action='store_true', help='also hash artifacts on this host')
    p = commands.add_parser('diff', help='report ALL changes between drafts; not a submission check')
    p.add_argument('a'); p.add_argument('b')
    args = parser.parse_args()
    try:
        if args.command == 'seal':
            bundle = seal(load(args.draft))
            with output_path(bundle['contract'], args.output).open('x') as handle:
                json.dump(bundle, handle, indent=2, ensure_ascii=False, allow_nan=False)
                handle.write('\n')
            print('SEALED ' + bundle['sha256'] + ' (not approval or worker readiness)')
        elif args.command == 'diff':
            a, b = validate(load(args.a)), validate(load(args.b))
            diff = differences(a, b)
            print('\n'.join(diff) if diff else 'IDENTICAL CONTRACTS')
            return int(bool(diff))
        else:
            contract = verify(load(args.bundle), args.sha256)
            if args.command == 'check':
                exact(contract['execution']['spec'], load(args.job), 'queue spec')
            if args.local_artifacts:
                verify_local_artifacts(contract)
            print('CONTRACT CHECK PASSED (submission requires run.py and worker preflight; '
                  'proves nothing unless the job file came from the queue record)')
        return 0
    except (ContractError, OSError, ValueError, TypeError, KeyError) as error:
        print(f'REJECTED: {error}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())

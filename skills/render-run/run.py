#!/usr/bin/env python3
"""Dispatch through a hash-pinned, reviewed Machine Queue adapter; never retry."""
import argparse
import copy
import hashlib
import json
from pathlib import Path
import sys
import types

sys.dont_write_bytecode = True
from check import exact, load, output_path, require, verify


def read_adapter(contract):
    artifact = contract['execution']['artifacts'][contract['execution']['adapter']]
    source = Path(artifact['path']).read_bytes()
    require(hashlib.sha256(source).hexdigest() == artifact['sha256'], 'adapter hash mismatch')
    module = types.ModuleType('render_run_adapter')
    module.__file__ = artifact['path']
    # Execute exactly the bytes hashed. Adapters must be trusted/reviewed code.
    exec(compile(source, artifact['path'], 'exec'), module.__dict__)
    require(getattr(module, 'API_VERSION', None) == 1, 'unsupported adapter API')
    require(callable(getattr(module, 'prepare', None)) and callable(getattr(module, 'submit', None)),
            'adapter must implement prepare and submit')
    return module


def dispatch(bundle, expected, record, adapter_loader=read_adapter):
    original = copy.deepcopy(verify(bundle, expected))
    adapter = adapter_loader(copy.deepcopy(original))
    prepared = adapter.prepare(copy.deepcopy(original))
    require(isinstance(prepared, dict) and set(prepared) == {'spec', 'runtime', 'artifacts', 'enforcement'},
            'invalid adapter preflight')
    ex = original['execution']
    for key in ('spec', 'runtime', 'artifacts'):
        exact(ex[key], prepared[key], f'worker {key}')
    exact({'contract_sha256': expected, 'atomic_worker_gate': True}, prepared['enforcement'], 'worker gate')
    # Durable record before the side effect; every later failure is uncertain.
    record({'state': 'submitting', 'contract_sha256': expected, 'spec': ex['spec']})
    try:
        receipt = adapter.submit(copy.deepcopy(ex['spec']), copy.deepcopy(prepared['enforcement']))
        require(isinstance(receipt, dict), 'invalid submission receipt')
        require(isinstance(receipt.get('job_id'), str) and bool(receipt['job_id']), 'missing job id')
        exact(expected, receipt.get('contract_sha256'), 'receipt contract hash')
        exact(ex['spec'], receipt.get('spec'), 'accepted job spec')
        result = {'state': 'accepted', 'contract_sha256': expected, 'job_id': receipt['job_id'], 'spec': ex['spec']}
        record(result)
        return result
    except BaseException:
        record({'state': 'uncertain', 'contract_sha256': expected, 'spec': ex['spec'],
                'action': 'Reconcile queue by job ID and pinned run key. Do not automatically retry.'})
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('bundle'); parser.add_argument('--sha256', required=True)
    parser.add_argument('--receipt', required=True, help='new project-local JSONL audit file')
    args = parser.parse_args()
    try:
        bundle = load(args.bundle)
        contract = verify(bundle, args.sha256)
        path = output_path(contract, args.receipt)
        with path.open('x') as handle:
            def record(value):
                import os
                handle.write(json.dumps(value, sort_keys=True, allow_nan=False) + '\n')
                handle.flush()
                os.fsync(handle.fileno())
            result = dispatch(bundle, args.sha256, record)
        print(f"ACCEPTED {result['job_id']} (not succeeded); receipt: {path}")
        return 0
    except Exception as error:
        print(f'STOPPED: {error}. If submission began, reconcile the receipt and queue; do not retry.', file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())

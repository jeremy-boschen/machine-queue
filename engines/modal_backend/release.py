"""Budgeted, single-deployment release gate. Never accepts terms or changes shared limits."""
import argparse
import ast
import hashlib
import json
import os
import time
import uuid
from pathlib import Path
from .core import ALLOWANCE, Ledger, atomic_json, digest
from .adapter import APP, ENV, GPUS


def validate_preflight(value, now=None):
    now = time.time() if now is None else now
    required = ('plan', 'workspace_usage_limit_usd', 'workspace_spend_limit_usd',
                'environment_budgets_enabled', 'checked_at', 'source', 'rates_checked_at')
    if any(k not in value for k in required):
        raise ValueError('account preflight is incomplete; inspect Usage & Billing')
    if not value['plan'] or value['source'] not in ('operator-dashboard', 'provider-api'):
        raise ValueError('account capability source must be explicit')
    if not 0 <= now - value['checked_at'] <= 86400:
        raise ValueError('account preflight must be from the last 24 hours')
    if not 0 <= now - value['rates_checked_at'] <= 86400:
        raise ValueError('refresh current provider rates before billable work')
    if value['workspace_usage_limit_usd'] < 10:
        raise ValueError('workspace gross limit is below the authorized test allowance; do not change it automatically')
    if value['environment_budgets_enabled'] and not value.get('project_environment_budget_usd'):
        raise ValueError('configure and verify this project environment budget first')
    if value.get('project_environment_budget_usd', 8) > 8:
        raise ValueError('project environment compute budget must leave non-compute margin')



def build_identity():
    """Fingerprint actual image layers, excluding runtime code mounts and functions."""
    folder = Path(__file__).parent
    stack = json.loads((folder/'stack.json').read_text())
    tree = ast.parse((folder/'deploy.py').read_text())
    image = next(n.value for n in tree.body if isinstance(n, ast.Assign)
                 and any(isinstance(t, ast.Name) and t.id == 'image' for t in n.targets))
    layers = []
    call = image
    while isinstance(call, ast.Call) and isinstance(call.func, ast.Attribute):
        method = call.func.attr
        copied = any(k.arg == 'copy' and isinstance(k.value, ast.Constant) and k.value.value is True for k in call.keywords)
        if method not in ('add_local_file', 'add_local_dir') or copied:
            layers.append([method, [ast.dump(a) for a in call.args],
                           [(k.arg, ast.dump(k.value)) for k in call.keywords]])
        call = call.func.value
    value = {'layers': layers, 'base': stack['base_image'], 'source': stack['source_archive_sha256'],
             'worker_lock': digest(folder/'worker-lock.txt')}
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def deploy(preflight, state_dir, gpu):
    from machine_queue.locking import single_instance
    with single_instance(Path(state_dir) / 'controller.lock'):
        return _deploy(preflight, state_dir, gpu)


def _deploy(preflight, state_dir, gpu):
    import modal
    cfg = json.loads(Path(preflight).read_text())
    validate_preflight(cfg)
    root = Path(state_dir)
    root.mkdir(parents=True, exist_ok=True)
    # The same name/environment and recreate prevent parallel GPU variants.
    f = modal.Function.from_name(APP, 'render', environment_name=ENV)
    try:
        stats = f.get_current_stats()
    except modal.exception.NotFoundError:
        stats = None
    if stats and (stats.num_total_runners or stats.backlog or stats.num_running_inputs):
        raise ValueError('project has live/queued work; drain and verify zero before release or GPU switch')
    ledger = Ledger(root/'budget.sqlite', allowance=ALLOWANCE)
    version = digest(Path(__file__).with_name('worker-lock.txt'))
    identity = build_identity()
    prior_path = root/'cloud-resources.json'
    prior = json.loads(prior_path.read_text()) if prior_path.exists() else {}
    if prior.get('build_identity') != identity:
        ledger.reserve('build:' + str(uuid.uuid4()), 0.75, {'purpose': 'bounded private image build', 'lock_sha256': version})
    os.environ['MQ_MODAL_GPU'] = gpu
    from . import deploy as deployment
    with modal.enable_output():
        deployment.app.deploy(environment_name=ENV, strategy='recreate')
    atomic_json(root/'cloud-resources.json', {'app': APP, 'environment': ENV, 'gpu': gpu, 'build_identity': identity,
        'volumes': [APP+'-models', APP+'-jobs'], 'dicts': [APP+'-state'],
        'gpu_functions': ['render'], 'cpu_functions': ['expire_interactive', 'watch_job'], 'scheduled_functions': [],
        'min_containers': 0, 'buffer_containers': 0, 'max_containers': 1,
        'snapshot_enabled': False, 'public_endpoints': [], 'deployed_at': time.time()})
    print(json.dumps({'deployment': APP, 'gpu': gpu, 'budget': ledger.summary()}), flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--preflight', type=Path, required=True)
    p.add_argument('--state-dir', type=Path, required=True)
    p.add_argument('--gpu', choices=list(GPUS), default='L40S', help='the default card; jobs may name another')
    a = p.parse_args()
    deploy(a.preflight, a.state_dir, a.gpu)


if __name__ == '__main__':
    main()

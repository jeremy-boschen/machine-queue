import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import types
import unittest

import check
import run

ROOT = Path(__file__).resolve().parent


class Contracts(unittest.TestCase):
    def setUp(self):
        (ROOT / '.tmp').mkdir(exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=ROOT / '.tmp')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.adapter_file = self.root / 'adapter.py'
        self.adapter_file.write_text('API_VERSION = 1\ndef prepare(c): raise RuntimeError("unsupported backend")\ndef submit(s, e): raise AssertionError("must not submit")\n')
        self.model_file = self.root / 'weights.bin'
        self.model_file.write_bytes(b'frozen model')
        self.c = {
            'schema_version': 2, 'name': 'test', 'version': 1, 'purpose': 'regression',
            'modalities': ['image'], 'project_root': str(self.root),
            'execution': {
                'spec': {'version': 2, 'kind': 'task', 'name': 'test', 'purpose': 'regression',
                         'pool': 'worker-gpu', 'task': 'test.render', 'revision': 1, 'engine': 'test-engine',
                         'client_ref': 'test-one', 'timeout_seconds': 60, 'output_timeout_seconds': 30,
                         'payload': {'seed': 9007199254740992, 'prompt': 'exact\ntext', 'negative': '',
                                     'mode': 't2i', 'shift': None, 'seeds': [1, 2],
                                     'graph': {'1': {'class_type': 'CLIPTextEncode', 'inputs': {'text': 'exact'}},
                                               '2': {'class_type': 'TestSampler', 'inputs': {'positive': ['1', 0]}}},
                                     'adapters': [{'name': 'a', 'strength_model': 1, 'strength_clip': 0.5}]}},
                'runtime': {'machine': 'worker-one', 'hardware': {'gpu': 'test-device'},
                            'software': {'engine': '1.2.3'}, 'determinism': {'enabled': True}},
                'artifacts': {
                    'adapter': {'role': 'adapter', 'path': str(self.adapter_file), 'sha256': check.file_hash(self.adapter_file)},
                    'model': {'role': 'model', 'path': str(self.model_file), 'sha256': check.file_hash(self.model_file)}},
                'adapter': 'adapter'},
            'verification': {'image': 'decoded_pixels_exact'}}
        self.calls = []
        self.records = []

    def fake(self, alter=None, receipt_alter=None, error=None):
        def prepare(c):
            data = {k: copy.deepcopy(c['execution'][k]) for k in ('spec', 'runtime', 'artifacts')}
            data['enforcement'] = {'contract_sha256': check.digest(c), 'atomic_worker_gate': True}
            if alter:
                alter(data)
            return data
        def submit(spec, enforcement):
            self.calls.append(copy.deepcopy(spec))
            if error:
                raise error
            receipt = {'job_id': 'test-job', 'contract_sha256': enforcement['contract_sha256'], 'spec': spec}
            if receipt_alter:
                receipt_alter(receipt)
            return receipt
        return lambda c: types.SimpleNamespace(prepare=prepare, submit=submit)

    def dispatch(self, loader):
        b = check.seal(self.c)
        return run.dispatch(b, b['sha256'], self.records.append, loader)

    def cli(self, *args):
        return subprocess.run([sys.executable, '-B', str(ROOT / 'check.py'), *map(str, args)],
                              capture_output=True, text=True, cwd=self.root)

    def write(self, name, value):
        p = self.root / name
        p.write_text(json.dumps(value))
        return p

    def test_empty_and_legacy_rejected(self):
        for c in ({}, {'pool': 'worker-gpu', 'seed': 1}):
            with self.assertRaises(check.ContractError):
                check.seal(c)

    def test_missing_and_extra_fields_rejected(self):
        for field in self.c:
            c = copy.deepcopy(self.c)
            del c[field]
            with self.assertRaises(check.ContractError):
                check.seal(c)
        self.c['extra'] = 1
        with self.assertRaises(check.ContractError):
            check.seal(self.c)

    def test_template_cannot_seal(self):
        with self.assertRaises(check.ContractError):
            check.seal(check.load(ROOT / 'TEMPLATE.json'))

    def test_valid_roundtrip(self):
        b = check.seal(self.c)
        self.assertEqual(check.verify(b, b['sha256']), self.c)
        check.verify_local_artifacts(self.c)

    def test_rehash_does_not_replace_external_pin(self):
        b = check.seal(self.c)
        expected = b['sha256']
        b['contract']['execution']['spec']['payload']['mode'] = 'edit'
        b['sha256'] = check.digest(b['contract'])
        with self.assertRaises(check.ContractError):
            check.verify(b, expected)

    def test_null_missing_and_values_differ(self):
        for a, b in (({'shift': None}, {'shift': 9}), ({'shift': None}, {}),
                     ({'x': False}, {'x': 0}), ({'x': 1}, {'x': 1.0})):
            with self.assertRaises(check.ContractError):
                check.exact(a, b, 'spec')

    def test_large_seed_compared_exactly(self):
        with self.assertRaises(check.ContractError):
            check.exact({'seed': 9007199254740992}, {'seed': 9007199254740993}, 'spec')

    def test_seed_lists_compare_in_order(self):
        check.exact({'seeds': [1, 2]}, {'seeds': [1, 2]}, 'spec')
        with self.assertRaises(check.ContractError):
            check.exact({'seeds': [1, 2]}, {'seeds': [2, 1]}, 'spec')

    def test_prompt_and_graph_changes_rejected_before_submit(self):
        mutations = [
            lambda d: d['spec']['payload'].update(prompt='new prose'),
            lambda d: d['spec']['payload']['graph']['1']['inputs'].update(text='rewritten'),
            lambda d: d['spec']['payload']['graph']['2']['inputs'].update(positive=['9', 0]),
            lambda d: d['spec']['payload']['graph']['1'].update(class_type='OtherEncoder'),
            lambda d: d['spec']['payload']['adapters'][0].update(strength_clip=0.9),
            lambda d: d['spec']['payload'].update(unsupported_new_setting=True),
            lambda d: d['spec']['payload'].update(mode='edit'),
            lambda d: d['spec']['payload'].update(seed=9007199254740993),
        ]
        for mutation in mutations:
            with self.subTest(mutation=mutation), self.assertRaises(check.ContractError):
                self.dispatch(self.fake(alter=mutation))
        self.assertEqual(self.calls, [])

    def test_worker_and_dependency_drift_rejected(self):
        mutations = [lambda d: d['runtime'].update(machine='other'),
                     lambda d: d['runtime']['software'].update(engine='1.2.4'),
                     lambda d: d['runtime']['hardware'].update(gpu='other'),
                     lambda d: d['artifacts']['model'].update(sha256='0' * 64),
                     lambda d: d['artifacts'].pop('model')]
        for mutation in mutations:
            with self.assertRaises(check.ContractError):
                self.dispatch(self.fake(alter=mutation))
        self.assertEqual(self.calls, [])

    def test_worker_gate_required(self):
        with self.assertRaises(check.ContractError):
            self.dispatch(self.fake(alter=lambda d: d['enforcement'].update(atomic_worker_gate=False)))
        self.assertEqual(self.calls, [])

    def test_backend_validation_failure_stops(self):
        def loader(c):
            def prepare(c):
                raise check.ContractError('unknown sampler or unmaterialized defaults')
            return types.SimpleNamespace(prepare=prepare, submit=lambda *a: self.calls.append(a))
        with self.assertRaises(check.ContractError):
            self.dispatch(loader)
        self.assertEqual(self.calls, [])

    def test_success_dispatches_exact_spec_once(self):
        result = self.dispatch(self.fake())
        self.assertEqual(result['state'], 'accepted')
        self.assertEqual(self.calls, [self.c['execution']['spec']])
        self.assertEqual([r['state'] for r in self.records], ['submitting', 'accepted'])

    def test_bad_receipt_is_uncertain_no_retry(self):
        with self.assertRaises(check.ContractError):
            self.dispatch(self.fake(receipt_alter=lambda r: r['spec']['payload'].update(seed=8)))
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(self.records[-1]['state'], 'uncertain')
        self.assertEqual(self.c['execution']['spec']['payload']['seed'], 9007199254740992)

    def test_submit_error_is_uncertain_no_retry(self):
        with self.assertRaises(ConnectionError):
            self.dispatch(self.fake(error=ConnectionError('lost response')))
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(self.records[-1]['state'], 'uncertain')

    def test_record_failure_prevents_submission(self):
        b = check.seal(self.c)
        def record(value):
            raise OSError('disk full')
        with self.assertRaises(OSError):
            run.dispatch(b, b['sha256'], record, self.fake())
        self.assertEqual(self.calls, [])

    def test_mutated_local_files_rejected(self):
        self.model_file.write_bytes(b'replaced model')
        with self.assertRaises(check.ContractError):
            check.verify_local_artifacts(self.c)

    def test_adapter_hash_verified_before_import(self):
        self.adapter_file.write_text('raise AssertionError("untrusted import executed")')
        with self.assertRaises(check.ContractError):
            run.read_adapter(self.c)

    def test_pinned_adapter_loads_and_refuses_unsupported(self):
        adapter = run.read_adapter(self.c)
        self.assertEqual(adapter.API_VERSION, 1)
        with self.assertRaisesRegex(RuntimeError, 'unsupported backend'):
            self.dispatch(run.read_adapter)
        self.assertEqual(self.records, [])

    def test_audio_video_contract_and_changes(self):
        self.c['modalities'] = ['video', 'audio']
        self.c['verification'] = {'video': 'decoded_frames_and_timestamps_exact', 'audio': 'decoded_pcm_exact'}
        self.c['execution']['spec']['payload'].update(sample_rate=48000, channels=2, lyrics='exact lyrics', fps=[24, 1])
        check.seal(self.c)
        for key, value in [('sample_rate', 44100), ('channels', 1), ('lyrics', 'new lyrics'), ('fps', [30, 1])]:
            with self.assertRaises(check.ContractError):
                self.dispatch(self.fake(alter=lambda d: d['spec']['payload'].update({key: value})))
        self.assertEqual(self.calls, [])

    def test_seed_sentinels_rejected(self):
        payload = self.c['execution']['spec']['payload']
        for bad in (-1, None, 'random', 1.0, [], [1, -1], {'random': True}, {}, {'a': None}):
            c = copy.deepcopy(self.c)
            c['execution']['spec']['payload']['seed'] = bad
            with self.subTest(bad=bad), self.assertRaises(check.ContractError):
                check.seal(c)
        c = copy.deepcopy(self.c)
        c['execution']['spec']['payload']['graph']['2']['inputs']['noise_seed'] = -1
        with self.assertRaises(check.ContractError):
            check.seal(c)
        payload['seed'] = 0
        check.seal(self.c)

    def test_windows_worker_paths_accepted_relative_rejected(self):
        for path, ok in (('/srv/ai/models/x.safetensors', True), ('E:\\blobs\\x', True), ('/srv/x', True),
                         ('models/x', False), ('x.safetensors', False)):
            c = copy.deepcopy(self.c)
            c['execution']['artifacts']['model']['path'] = path
            if ok:
                check.seal(c)
            else:
                with self.assertRaises(check.ContractError):
                    check.seal(c)

    def test_modality_verification_required(self):
        self.c['modalities'] = ['audio']
        with self.assertRaises(check.ContractError):
            check.seal(self.c)

    def test_duplicate_keys_and_nonfinite_rejected(self):
        for data in ('{"x":1,"x":2}', '{"x":NaN}', '{"x":Infinity}'):
            p = self.root / 'bad.json'
            p.write_text(data)
            with self.assertRaises(check.ContractError):
                check.load(p)

    def test_v1_workflow_supported_and_command_rejected(self):
        spec = self.c['execution']['spec']
        spec.update(version=1, kind='comfy', workflow=spec['payload']['graph'])
        spec['idempotency_key'] = spec.pop('client_ref')
        for key in ('task', 'revision', 'engine', 'payload'):
            del spec[key]
        check.seal(self.c)
        spec['kind'] = 'command'
        with self.assertRaises(check.ContractError):
            check.seal(self.c)

    def test_cli_seal_verify_check_diff_and_no_overwrite(self):
        draft = self.write('draft.json', self.c)
        sealed = self.root / 'lock.json'
        expected = check.digest(self.c)
        self.assertEqual(self.cli('seal', draft, sealed).returncode, 0)
        self.assertNotEqual(self.cli('seal', draft, sealed).returncode, 0)
        self.assertEqual(self.cli('verify', sealed, '--sha256', expected, '--local-artifacts').returncode, 0)
        job = self.write('job.json', self.c['execution']['spec'])
        self.assertEqual(self.cli('check', sealed, job, '--sha256', expected).returncode, 0)
        self.assertNotEqual(self.cli('check', sealed, job, '--sha256', expected, '--allow', 'seed').returncode, 0)
        self.assertEqual(self.cli('diff', draft, draft).returncode, 0)
        self.c['execution']['spec']['payload']['seed'] += 1
        other = self.write('other.json', self.c)
        result = self.cli('diff', draft, other)
        self.assertEqual(result.returncode, 1)
        self.assertIn('/execution/spec/payload/seed', result.stdout)

    def test_output_outside_project_rejected(self):
        with self.assertRaises(check.ContractError):
            check.output_path(self.c, ROOT / 'outside.json')

    def test_v2_run_identifier_matches_queue_api(self):
        self.c['execution']['spec']['idempotency_key'] = 'unsupported-field'
        with self.assertRaises(check.ContractError):
            check.seal(self.c)
        del self.c['execution']['spec']['idempotency_key']
        del self.c['execution']['spec']['client_ref']
        with self.assertRaises(check.ContractError):
            check.seal(self.c)

    def test_runner_cli_stops_for_unsupported_backend(self):
        b = check.seal(self.c)
        bundle = self.write('bundle.json', b)
        receipt = self.root / 'receipt.jsonl'
        result = subprocess.run([sys.executable, '-B', str(ROOT / 'run.py'), str(bundle),
                                 '--sha256', b['sha256'], '--receipt', str(receipt)],
                                capture_output=True, text=True, cwd=self.root)
        self.assertEqual(result.returncode, 1)
        self.assertIn('unsupported backend', result.stderr)
        self.assertEqual(receipt.read_text(), '')


if __name__ == '__main__':
    unittest.main()

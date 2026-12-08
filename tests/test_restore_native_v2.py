"""Verifica a restauração com AWS CLI simulada, sem credenciais ou rede."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

PLAYBOOK = Path(__file__).resolve().parents[1] / 'restore_playbook_native_v2.yml'
MOCK_AWS = '''#!/usr/bin/env python3
import json, os, sys
from pathlib import Path
p = Path(os.environ['RESTORE_TEST_STATE'])
s = json.loads(p.read_text())
a = sys.argv
if a[2] == 'get-bucket-versioning':
    print(json.dumps({'Status': 'Enabled'}))
elif a[2] == 'list-object-versions':
    prefix = a[a.index('--prefix') + 1]
    versions, markers = [], []
    for key, deleted in s['objects'].items():
        if key.startswith(prefix):
            obj = dict(Key=key, VersionId='content', IsLatest=not deleted,
                       LastModified='2026-03-10T12:00:00Z')
            versions.append(obj)
            if deleted:
                markers.append(dict(obj, VersionId='marker', IsLatest=True))
    print(json.dumps(dict(Versions=versions, DeleteMarkers=markers)))
elif a[2] == 'delete-object':
    key = a[a.index('--key') + 1]
    assert a[a.index('--version-id') + 1] == 'marker'
    s['deleted'].append(key)
    s['objects'][key] = False
    p.write_text(json.dumps(s))
    print('{}')
else:
    raise SystemExit(2)
'''


class RestoreTests(unittest.TestCase):
    def run_case(self, extra, objects, expected, success=True):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            aws = root / 'aws'
            aws.write_text(MOCK_AWS)
            aws.chmod(0o700)
            state = root / 'state.json'
            state.write_text(json.dumps(dict(objects=objects, deleted=[])))
            # Isola host_vars reais e usa somente os dados sintéticos do cenário.
            playbook = root / 'restore.yml'
            playbook.write_text(PLAYBOOK.read_text())
            variables = dict(bucket='test-bucket', version_retention_days=30,
                             aws_cli_binary=str(aws), **extra)
            result = subprocess.run(
                ['ansible-playbook', str(playbook), '-e', json.dumps(variables)],
                env=dict(os.environ, RESTORE_TEST_STATE=str(state),
                         ANSIBLE_LOCAL_TEMP=str(root / 'ansible-tmp'),
                         ANSIBLE_REMOTE_TEMP=str(root / 'remote-tmp')),
                capture_output=True, text=True,
            )
            self.assertEqual(result.returncode == 0, success, result.stdout + result.stderr)
            self.assertEqual(sorted(json.loads(state.read_text())['deleted']), sorted(expected))

    def test_scenarios(self):
        cases = [
            (dict(prefixes='A, B', object_keys='a.txt, b.txt'),
             {'A/a.txt': True, 'B/a.txt': True, 'B/b.txt': False}, ['A/a.txt', 'B/a.txt'], True),
            (dict(prefixes='A/', object_keys='a.txt'), {'A/a.txt': True}, ['A/a.txt'], True),
            (dict(prefixes=[''], object_keys=['a.txt']), {'a.txt': True}, ['a.txt'], True),
            (dict(prefixes='A, B', object_keys='s3://test-bucket/B/a.txt'),
             {'A/a.txt': True, 'B/a.txt': True}, ['B/a.txt'], True),
            (dict(prefixes='A', object_keys='missing.txt'), {'A/a.txt': True}, [], False),
            (dict(prefixes='A', object_keys='a.txt,'), {'A/a.txt': True}, [], False),
            (dict(prefixes=['A/', 'A/sub/']),
             {'A/a.txt': True, 'A/sub/b.txt': True}, ['A/a.txt', 'A/sub/b.txt'], True),
            (dict(prefixes='A', object_keys='a.txt', date_from='2026-03-11T00:00:00Z'),
             {'A/a.txt': True}, [], True),
            (dict(prefixes='A', date_from='2026-01-01T00:00:00Z', date_to='2026-03-01T00:00:00Z'),
             {'A/a.txt': True}, [], True),
            (dict(prefixes='A', object_keys='s3://other-bucket/A/a.txt'),
             {'A/a.txt': True}, [], False),
        ]
        for case in cases:
            with self.subTest(extra=case[0]):
                self.run_case(*case)


if __name__ == '__main__':
    unittest.main()

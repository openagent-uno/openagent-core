"""The release build entry point builds reproducibly.

packaging/build.py runs in a small synthetic git repository with a stand-in
`uv` that records how it is called and writes a minimal wheel: no package is
built, nothing is downloaded.
"""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest

ROOT = Path(__file__).resolve().parents[2]

FAKE_UV = textwrap.dedent('''\
    #!{python}
    import json, os, sys, zipfile
    from pathlib import Path
    if sys.argv[1:] == ['--version']:
        print('uv 0.0.0-test'); sys.exit(0)
    args = sys.argv[1:]
    out = Path(args[args.index('--out-dir') + 1])
    source = Path(args[-1])
    with open(os.environ['FAKE_UV_LOG'], 'a') as log:
        log.write(json.dumps({{'args': args, 'epoch': os.environ.get('SOURCE_DATE_EPOCH')}}) + '\\n')
    name = 'pkg_' + str(abs(hash(source.name)) % 10**6)
    with zipfile.ZipFile(out / f'{{name}}-1.0-py3-none-any.whl', 'w') as wheel:
        wheel.writestr(f'{{name}}-1.0.dist-info/METADATA', f'Metadata-Version: 2.1\\nName: {{name}}\\nVersion: 1.0\\n')
''')


@unittest.skipUnless(os.name == 'posix' and shutil.which('git'), 'POSIX stand-in executable and git')
class ReleaseBuildReproducibility(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.base = Path(temporary.name).resolve()
        self.repo = self.base / 'repo'
        (self.repo / 'packaging').mkdir(parents=True)
        shutil.copy(ROOT / 'packaging/build.py', self.repo / 'packaging/build.py')
        shutil.copy(ROOT / 'packaging/build-constraints.txt', self.repo / 'packaging/build-constraints.txt')
        (self.repo / 'pyproject.toml').write_text('[project]\nname = "neutral"\nversion = "1.0"\n')
        runtime = self.repo / 'packages/runtime/src/openagent_core'
        runtime.mkdir(parents=True)
        (runtime / '__init__.py').write_text('__version__ = "1.0"\n')
        git = ['git', '-C', str(self.repo), '-c', 'user.name=Neutral', '-c', 'user.email=neutral@example.invalid']
        subprocess.run(['git', 'init', '-q', str(self.repo)], check=True)
        subprocess.run([*git, 'add', '-A'], check=True)
        subprocess.run([*git, 'commit', '-q', '-m', 'neutral', '--date', '2026-01-02T03:04:05Z'],
                       check=True, env={**os.environ, 'GIT_COMMITTER_DATE': '2026-01-02T03:04:05Z'})
        self.bin = self.base / 'bin'
        self.bin.mkdir()
        uv = self.bin / 'uv'
        uv.write_text(FAKE_UV.format(python=sys.executable))
        uv.chmod(0o755)

    def build(self, name):
        log = self.base / f'{name}.log'
        env = {**os.environ, 'PATH': f'{self.bin}{os.pathsep}{os.environ.get("PATH", "")}', 'FAKE_UV_LOG': str(log)}
        env.pop('SOURCE_DATE_EPOCH', None)
        subprocess.run([sys.executable, str(self.repo / 'packaging/build.py'), '--out', str(self.base / name)],
                       check=True, env=env, capture_output=True, text=True)
        calls = [json.loads(line) for line in log.read_text().splitlines()]
        return calls, json.loads((self.base / name / 'manifest.json').read_text())

    def test_every_package_builds_with_the_fixed_backend_and_the_commit_time(self):
        calls, manifest = self.build('first')
        commit_time = subprocess.check_output(['git', '-C', str(self.repo), 'log', '-1', '--format=%ct'], text=True).strip()
        self.assertGreater(len(calls), 1)
        constraints = str(self.repo / 'packaging/build-constraints.txt')
        for call in calls:
            self.assertEqual(call['args'][call['args'].index('--build-constraints') + 1], constraints)
            self.assertEqual(call['epoch'], commit_time)
        self.assertEqual(manifest['builder']['source_date_epoch'], int(commit_time))
        self.assertEqual(manifest['builder']['uv'], 'uv 0.0.0-test')
        self.assertEqual(len(manifest['builder']['build_constraints_sha256']), 64)

    def test_the_backend_is_pinned_exactly(self):
        pins = [line for line in (ROOT / 'packaging/build-constraints.txt').read_text().splitlines()
                if line.strip() and not line.startswith('#')]
        self.assertEqual(sorted(pin.split('==')[0] for pin in pins), ['hatchling', 'setuptools', 'wheel'])
        self.assertTrue(all('==' in pin for pin in pins))


if __name__ == '__main__':
    unittest.main()

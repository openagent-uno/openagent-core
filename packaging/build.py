#!/usr/bin/env python3
"""Build wheels from one clean source snapshot, never a stale build/lib tree."""
from __future__ import annotations
import argparse
import ast
import tomllib
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import zipfile
from email.parser import BytesParser

PACKAGES = (
    '.', 'packages/storage-sqlite', 'packages/storage-postgres', 'packages/storage-mongodb', 'packages/modules',
    'packages/module-sessions', 'packages/module-search', 'packages/module-vault',
    'packages/module-mcp', 'packages/module-workflows', 'packages/module-scheduler',
    'packages/module-events', 'packages/module-delegation', 'packages/module-skills',
    'packages/module-models', 'packages/module-budget', 'packages/module-attachments',
    'packages/module-logs', 'packages/module-ptc', 'packages/module-tool-discovery',
    'packages/module-full', 'packages/capability-host', 'packages/gateway',
    'packages/artifacts-sql', 'packages/instances', 'sdk/python', 'examples/reference-host',
)


def command(*args,cwd):
    return subprocess.check_output(args,cwd=cwd).decode().strip()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out',type=Path,required=True)
    options=parser.parse_args()
    root=Path(__file__).resolve().parents[1]
    project_version=tomllib.loads((root/'pyproject.toml').read_text())['project']['version']
    tree=ast.parse((root/'packages/runtime/src/openagent_core/__init__.py').read_text())
    runtime_version=next(ast.literal_eval(node.value) for node in tree.body
        if isinstance(node,ast.Assign) and any(isinstance(target,ast.Name) and target.id=='__version__' for target in node.targets))
    if runtime_version != project_version:
        parser.error('Runtime version constant must match the package before building')
    output=options.out.resolve();output.mkdir(parents=True,exist_ok=True)
    if any(output.glob('*.whl')):
        parser.error('Use an empty output directory to avoid mixing source snapshots')
    if shutil.which('uv') is None:
        parser.error('Install the uv build frontend before building')
    revision=command('git','rev-parse','HEAD',cwd=root)
    dirty=bool(command('git','status','--porcelain',cwd=root))
    # Reproducible builds: the snapshot's files are new on every build, so
    # the archive timestamps come from the commit (SOURCE_DATE_EPOCH), and
    # the build backend is the one fixed in build-constraints.txt.
    constraints=root/'packaging/build-constraints.txt'
    epoch=command('git','log','-1','--format=%ct',cwd=root)
    environment={**os.environ,'SOURCE_DATE_EPOCH':epoch}
    names=subprocess.check_output(['git','ls-files','-z','--cached','--others','--exclude-standard'],cwd=root).decode().split('\0')
    sources={}
    with tempfile.TemporaryDirectory(prefix='openagent-core-build-') as temporary:
        snapshot=Path(temporary)/'source';snapshot.mkdir()
        for name in sorted(set(names)-{''}):
            source=root/name
            if not source.is_file():continue
            if source.is_symlink():raise ValueError('Source snapshot cannot follow symbolic links: '+name)
            data=source.read_bytes();sources[name]=hashlib.sha256(data).hexdigest()
            destination=snapshot/name;destination.parent.mkdir(parents=True,exist_ok=True)
            destination.write_bytes(data);shutil.copymode(source,destination)
        for name in PACKAGES:
            result=subprocess.run(['uv','build','--wheel','--build-constraints',str(constraints),'--out-dir',str(output),str(snapshot/name)],
                text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,env=environment)
            if result.returncode:
                raise RuntimeError(f'Build failed for {name}:\n'+result.stdout)
            print('Built '+name,flush=True)
    wheels=[]
    for wheel in sorted(output.glob('*.whl')):
        with zipfile.ZipFile(wheel) as archive:
            metadata=BytesParser().parsebytes(archive.read(next(name for name in archive.namelist() if name.endswith('.dist-info/METADATA'))))
        wheels.append({'file':wheel.name,'name':metadata['Name'],'version':metadata['Version'],
            'sha256':hashlib.sha256(wheel.read_bytes()).hexdigest(),'bytes':wheel.stat().st_size})
    source_digest=hashlib.sha256(json.dumps(sources,sort_keys=True,separators=(',',':')).encode()).hexdigest()
    builder={'uv':command('uv','--version',cwd=root),'source_date_epoch':int(epoch),
             'build_constraints_sha256':hashlib.sha256(constraints.read_bytes()).hexdigest()}
    manifest={'format':1,'repository_commit':revision,'dirty_snapshot':dirty,'source_sha256':source_digest,
              'sources':sources,'builder':builder,'wheels':wheels}
    (output/'manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')
    print('Manifest: '+str(output/'manifest.json'))


if __name__=='__main__':main()

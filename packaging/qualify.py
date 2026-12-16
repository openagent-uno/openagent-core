#!/usr/bin/env python3
"""Qualify one immutable Core wheel cohort in a new, independent environment.

No standalone installation, source overlays or global package changes. Source
tests and isolated children share the candidate wheel versions; Node tests use
the SDK lockfile rather than an arbitrary global TypeScript compiler.
"""
from __future__ import annotations

import argparse
from email.parser import BytesParser
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tomllib
import venv
import zipfile
from urllib.parse import urlsplit


def candidate_wheels(directory: Path, *, allow_dirty: bool = False) -> tuple[dict, list[Path]]:
    manifest = json.loads((directory / "manifest.json").read_text())
    if manifest.get("format") != 1 or (manifest.get("dirty_snapshot") is not False and not allow_dirty):
        raise ValueError("Qualification requires a clean, format-1 source manifest")
    rows = manifest.get("wheels")
    if not isinstance(rows, list) or not rows:
        raise ValueError("The candidate wheel cohort is empty")
    paths, names = [], set()
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("Invalid candidate wheel entry")
        name = row.get("file")
        if not isinstance(name, str) or Path(name).name != name or not name.endswith(".whl"):
            raise ValueError("A wheel must be a direct file in the candidate directory")
        path = directory / name
        if path.is_symlink() or not path.is_file():
            raise ValueError("A candidate wheel is missing or symbolic")
        if hashlib.sha256(path.read_bytes()).hexdigest() != row.get("sha256"):
            raise ValueError("Candidate wheel digest mismatch: " + name)
        with zipfile.ZipFile(path) as archive:
            entries = [item for item in archive.namelist() if item.endswith(".dist-info/METADATA")]
            if len(entries) != 1:
                raise ValueError("Wheel metadata is ambiguous")
            metadata = BytesParser().parsebytes(archive.read(entries[0]))
        distribution = metadata["Name"]
        if distribution in names or distribution != row.get("name") or metadata["Version"] != row.get("version"):
            raise ValueError("Candidate metadata does not match its exact manifest")
        names.add(distribution)
        paths.append(path)
    return manifest, paths


def locked_test_requirements(lock: Path, wheelhouse: Path, destination: Path) -> Path:
    """Use predownloaded test wheels only when their original lock digest matches."""
    lines = []
    for line in lock.read_text().splitlines():
        if line.lstrip().startswith("#") or " @ " not in line:
            lines.append(line)
            continue
        requirement, reference = line.split(" @ ", 1)
        url, separator, expected = reference.rpartition("#sha256=")
        name = Path(urlsplit(url).path).name
        if not separator or not name.endswith(".whl"):
            raise ValueError("Expected a digest-pinned test wheel URL")
        wheel = wheelhouse / name
        if wheel.is_symlink() or not wheel.is_file():
            raise ValueError("A pinned test wheel is missing or symbolic: " + name)
        if hashlib.sha256(wheel.read_bytes()).hexdigest() != expected:
            raise ValueError("Pinned test wheel digest mismatch: " + name)
        lines.append(f"{requirement} @ {wheel.as_uri()}#sha256={expected}")
    destination.write_text("\n".join(lines) + "\n")
    return destination


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wheels", required=True, type=Path)
    parser.add_argument("--environment", required=True, type=Path)
    parser.add_argument("--test-wheelhouse", type=Path,
                        help="Use predownloaded URL dependencies matching the test lock hashes")
    parser.add_argument("--allow-dirty-source", action="store_true",
                        help="Development only: record, but do not qualify, an uncommitted build")
    options = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    directory = options.wheels.resolve()
    environment = options.environment.resolve()
    if environment.exists():
        parser.error("Use a new environment; existing environments are never modified")
    uv, npm = shutil.which("uv"), shutil.which("npm")
    if uv is None or npm is None:
        parser.error("Install uv and Node/npm in the build toolchain")
    manifest, wheels = candidate_wheels(directory, allow_dirty=options.allow_dirty_source)
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
    if manifest["repository_commit"] != revision:
        parser.error("Source tests must match the candidate manifest commit")
    for name, digest in manifest["sources"].items():
        path = root / name
        if Path(name).is_absolute() or ".." in Path(name).parts or path.is_symlink() or not path.is_file():
            parser.error("Invalid or missing candidate source")
        if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
            parser.error("Source changed after wheel build: " + name)
    version = tomllib.loads((root / "pyproject.toml").read_text())["project"]["version"]
    venv.EnvBuilder(with_pip=True).create(environment)
    python = environment / ("Scripts/python.exe" if sys.platform == "win32" else "bin/python")
    requirements = root / "packaging/requirements-test.txt"
    if options.test_wheelhouse:
        requirements = locked_test_requirements(requirements, options.test_wheelhouse.resolve(),
                                                environment / "locked-test-requirements.txt")
    def run(*command, cwd=root):
        subprocess.run([str(value) for value in command], cwd=cwd, check=True)
    run(uv, "pip", "install", "--python", python, "--find-links", directory,
        "-r", requirements, *wheels, "openagent-instances[postgres]",
        f"openagent-core[engine,providers,subscriptions,subscription-host,audio,retrieval,modules]=={version}")
    run(uv, "pip", "check", "--python", python)
    # -I proves that installed entrypoints and children do not borrow source
    # PYTHONPATH. The full test process may then use its normal source fixtures.
    probe = subprocess.check_output([str(python), "-I", "-c",
        "import importlib.metadata as m,json,openagent_core; "
        "print(json.dumps({'core':openagent_core.__version__, 'distributions':"
        "{d.metadata['Name']:d.version for d in m.distributions()}}))"], cwd=environment, text=True)
    installed = json.loads(probe)
    if installed["core"] != version:
        raise RuntimeError("The isolated worker does not use the candidate runtime")
    for row in manifest["wheels"]:
        if installed["distributions"].get(row["name"]) != row["version"]:
            raise RuntimeError("The installed optional module does not match its candidate")
    (directory / "installed-environment.json").write_text(json.dumps(installed, indent=2) + "\n")
    minimal = environment / "subscription-host"
    venv.EnvBuilder(with_pip=True).create(minimal)
    minimal_python = minimal / ("Scripts/python.exe" if sys.platform == "win32" else "bin/python")
    run(uv, "pip", "install", "--python", minimal_python, "--find-links", directory,
        f"openagent-core[subscription-host]=={version}")
    run(minimal_python, "-I", "-c", """
import asyncio, sys, tempfile
from pathlib import Path
from openagent_core.subscriptions.service import SubscriptionService
from openagent_core.subscriptions.host import create_app
async def check():
    with tempfile.TemporaryDirectory() as temporary:
        for provider in ('claude', 'codex'):
            service = SubscriptionService(provider, Path(temporary) / (provider + '.json'))
            try:
                assert create_app(service, api_key='qualification-inference', admin_api_key='qualification-admin')
            finally:
                await service.close()
asyncio.run(check())
assert 'openagent_core.models.native_provider' not in sys.modules
assert not {'yaml', 'aiosqlite', 'sqlalchemy', 'mcp', 'rich'} & sys.modules.keys()
""", cwd=minimal)
    run(npm, "--prefix", root / "sdk/typescript", "ci", "--ignore-scripts", "--no-audit", "--no-fund")
    run(npm, "--prefix", root / "sdk/typescript", "test")
    sdk_dir = root / "sdk/typescript"
    sdk_package = json.loads((sdk_dir / "package.json").read_text())
    tarballs = json.loads(subprocess.check_output(
        [npm, "pack", "--json", "--ignore-scripts", "--pack-destination", str(directory)],
        cwd=sdk_dir, text=True,
    ))
    packed, = tarballs
    if (packed["name"], packed["version"]) != (sdk_package["name"], sdk_package["version"]):
        raise ValueError("Packed SDK identity differs from the tested package")
    archive = directory / packed["filename"]
    sdk_app = environment / "sdk-application"
    sdk_app.mkdir()
    (sdk_app / "package.json").write_text('{"private":true,"type":"module"}')
    run(npm, "install", "--offline", "--ignore-scripts", "--no-audit", "--no-fund", archive, cwd=sdk_app)
    fixture = sdk_app / "live-gateway.mjs"
    shutil.copyfile(sdk_dir / "test/live-gateway.mjs", fixture)
    os.environ["OPENAGENT_TEST_INSTALLED_JS_FIXTURE"] = str(fixture)
    # The development pytest config adds every source package to sys.path.
    # Qualification must exercise the installed cohort, including its optional
    # modules and package data, rather than importing those source directories.
    run(python, "-m", "pytest", "-o", "pythonpath=", "tests/public", "tests/prompts", "packages/instances/tests", "-q",
        "--junitxml", directory / "public-engine-tests.xml")
    run(python, "-m", "unittest", "discover", "-s", "packages/artifacts-sql/tests", "-v")
    javascript_sdk = {
        "name": packed["name"],
        "version": packed["version"],
        "file": archive.name,
        "sha256": hashlib.sha256(archive.read_bytes()).hexdigest(),
    }
    manifest["javascript_sdk"] = javascript_sdk
    (directory / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    receipt = {"format": 1, "status": "development-tests-passed" if manifest["dirty_snapshot"] else "installed-engine-tests-passed",
               "repository_commit": revision, "core_version": version,
               "manifest_sha256": hashlib.sha256((directory / "manifest.json").read_bytes()).hexdigest(),
               "dirty_source": manifest["dirty_snapshot"], "dependency_check": "passed",
               "typescript": "locked SDK build, unit test and live gateway fixture passed",
               "javascript_sdk": javascript_sdk,
               "subscription_host": "isolated subscription-only installation and both service lifecycles passed",
               "python_suites": ["tests/public", "tests/prompts", "packages/instances/tests", "packages/artifacts-sql/tests"],
               "models_or_live_channels_qualified": False}
    (directory / "engine-qualification.json").write_text(json.dumps(receipt, indent=2) + "\n")


if __name__ == "__main__":
    main()

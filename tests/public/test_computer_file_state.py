"""Run the local computer authority contracts on the actual host filesystem."""

import importlib
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from openagent_core.computer_volumes import LocalVolume
from openagent_core.controller_store import FileVolumeStore
from openagent_core.private_paths import require_private_file
from openagent_core.remote_computers import RecipientFence, RemoteComputers, StaleController


class ComputerFileState(unittest.TestCase):
    def test_public_computer_contracts_import_on_this_operating_system(self):
        for name in ("remote_computers", "computer_fencing", "computer_volumes", "controller_store"):
            with self.subTest(module=name):
                importlib.import_module(f"openagent_core.{name}")

    def test_remote_controller_admits_a_private_operator_directory(self):
        with TemporaryDirectory() as folder:
            directory = Path(folder).resolve() / "remote"
            directory.mkdir(mode=0o700)
            controller = RemoteComputers(directory, object(), plaintext=True)
            self.assertEqual(controller.home, directory)
            state = directory / "operator-state"
            with state.open("xb") as file:
                state.chmod(0o600)
                require_private_file(file.fileno())

    def test_fence_and_controller_records_survive_reopening(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            fence = RecipientFence(root / "recipient")
            self.assertEqual(fence.admit(1), 1)
            self.assertEqual(fence.admit(2), 2)
            reopened = RecipientFence(root / "recipient")
            self.assertEqual(reopened.current(), 2)
            with self.assertRaises(StaleController), reopened.holding(1):
                self.fail("A superseded controller reached the computer")
            with reopened.holding(2):
                pass

            with FileVolumeStore(root / "controller").record("allocation") as (record, save):
                record["generation"] = 4
                save()
            with FileVolumeStore(root / "controller").record("allocation") as (record, _):
                self.assertEqual(record["generation"], 4)

    def test_a_second_process_cannot_become_the_writer_before_release(self):
        program = """
import sys
from openagent_core.computer_volumes import LocalVolume, VolumeBusy

volume = LocalVolume(sys.argv[1], "allocation")
try:
    volume.claim("other-machine", 2)
except VolumeBusy:
    sys.exit(0)
raise AssertionError("A second process acquired a live volume")
"""
        with TemporaryDirectory() as folder:
            volume = LocalVolume(folder, "allocation")
            with volume.claim("machine", 1) as claim:
                child = subprocess.run(
                    [sys.executable, "-B", "-c", program, folder],
                    capture_output=True,
                    text=True,
                    timeout=15,
                )
                self.assertEqual(child.returncode, 0, child.stderr)
                claim.stop()

            reopened = LocalVolume(folder, "allocation")
            self.assertTrue(reopened.state()["writer"]["stopped"])
            with reopened.claim("machine", 1, resume=True) as claim:
                claim.stop()

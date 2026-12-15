"""New outputs can only use the turn's own scratch files."""
import gc
import os
from pathlib import Path
from unittest import TestCase

from openagent_core.document_attachments import _OutputDirectory


class StagedDocumentFiles(TestCase):
    def test_turns_do_not_share_paths_or_links(self):
        first, second = _OutputDirectory(), _OutputDirectory()
        self.addCleanup(first.close)
        self.addCleanup(second.close)
        source = first.path / "output.dat"
        source.write_bytes(b"one")
        self.assertEqual(first.read(source), b"one")
        with self.assertRaises(ValueError):
            second.read(source)
        for path in (second.path / ".." / first.path.name / source.name,
                     second.path / "child" / "x", Path("unrelated")):
            with self.assertRaises(ValueError):
                second.read(path)
        if os.name != "nt":
            symbolic = second.path / "linked.dat"
            symbolic.symlink_to(source)
            with self.assertRaises((OSError, ValueError)):
                second.read(symbolic)
            linked = second.path / "copy.dat"
            os.link(source, linked)
            with self.assertRaises(ValueError):
                second.read(linked)
            fifo = first.path / "pipe"
            os.mkfifo(fifo)
            with self.assertRaises((OSError, ValueError)):
                first.read(fifo)

    def test_directory_replacement_does_not_authorize_read_or_cleanup(self):
        space = _OutputDirectory()
        original = space.path
        moved = original.with_suffix(".moved")
        original.rename(moved)
        self.addCleanup(moved.rmdir)
        original.mkdir()
        self.addCleanup(original.rmdir)
        foreign = original / "another.bin"
        foreign.write_bytes(b"other")
        self.addCleanup(foreign.unlink)
        with self.assertRaises(ValueError):
            space.read(foreign)
        space.close()
        del space
        gc.collect()
        self.assertEqual(foreign.read_bytes(), b"other")

import json
import os
from pathlib import Path
import tempfile
import unittest

from benchmarks.suites import cargo_worktrees as suite
from benchmarks.suites.cargo_worktree_fixtures import generate_synthetic


class Worktrees(unittest.TestCase):
    def test_pinned_workspace(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            members = generate_synthetic(root, "small")
            main = (root / "app/src/main.rs").read_text()
            lock = (root / "Cargo.lock").read_text()
            for member in members:
                self.assertIn(f"{member}::MARKER", main)
                self.assertIn(f'name = "{member}"', lock)

    def test_identical_inputs(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            first = root / "first"
            second = root / "second"
            for directory in (first, second):
                directory.mkdir()
                suite.registry(directory, 2, 10)
            for path in first.rglob("*"):
                if path.is_file():
                    self.assertEqual(path.read_bytes(), (second / path.relative_to(first)).read_bytes())

    def test_shared_bytes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "file").write_bytes(b"payload")
            os.link(root / "file", root / "link")
            self.assertEqual(suite.disk(root)["logical"], 7)

    def test_smoke(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "result.json"
            suite.main(["--output", str(path)])
            rows = json.loads(path.read_text())["samples"][0]["rows"]
            self.assertEqual([row["libraries"] for row in rows], [1, 1, 0])

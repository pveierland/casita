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

    def test_matrix_boundaries(self):
        from benchmarks.suites.cargo_matrix import cases
        pressure = {int(name.split("-")[1]) for group, name, _ in cases() if group == "pressure"}
        for boundary in (32, 128, 256):
            self.assertLessEqual({boundary - 1, boundary, boundary + 1}, pressure)
        self.assertIn(272, pressure)
        large = {int(name.split("-")[1]) for group, name, _ in cases() if group == "large"}
        self.assertEqual(large, {4095, 4096, 4097})

    def test_two_writers_and_fresh_readers(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "result.json"
            suite.main(["--scenario", "divergent", "--clients", "2", "--output", str(path)])
            rows = json.loads(path.read_text())["samples"][0]["rows"]
            self.assertEqual([row["phase"] for row in rows], ["concurrent"] * 2 + ["restored"] * 2)

    def test_publication_wait_needs_a_writable_destination_and_a_bound(self):
        from benchmarks.suites import cargo_projects
        for mode, seconds in [("off", "1"), ("unavailable", "1"), ("directory", "0"), ("directory", "301")]:
            with self.subTest(mode=mode, seconds=seconds), self.assertRaises(SystemExit) as exc:
                cargo_projects.main(["--mode", mode, "--publication-wait", seconds])
            self.assertEqual(exc.exception.code, 2)

    def test_linked_project(self):
        from benchmarks.suites import cargo_projects
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "results.json"
            cargo_projects.main(["--output", str(path)])
            phases = json.loads(path.read_text())["phases"]
            self.assertEqual([phase["rustc"] for phase in phases], [2, 2, 0])

    def test_service_tail_includes_deadlines_but_goodput_excludes_them(self):
        from benchmarks.suites.cargo_projects import service_traffic
        ok = dict(method="Put", outcome="STATUS_STORED", error=None, elapsed_us=30, bytes=64)
        failed = dict(ok, error="Deadline", outcome="error", elapsed_us=200000)
        conflict = dict(ok, method="PutIf", outcome="STATUS_CONFLICT")
        result = service_traffic([ok, failed, conflict], 2)
        self.assertEqual(result["Put"]["transfer_bytes_s"], 32)
        self.assertEqual(result["Put"]["attempts_s"], 1)
        self.assertEqual(result["Put"]["p50_us"], 30)
        self.assertEqual(result["Put"]["p99_us"], 200000)
        self.assertEqual(result["Put"]["errors"], {"Deadline": 1})
        self.assertEqual(result["PutIf"]["transfers"], 0)
        self.assertEqual(service_traffic([], 1), {})

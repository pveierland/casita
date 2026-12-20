import tempfile
import unittest
from pathlib import Path

from benchmarks import all as runner, cli
from benchmarks.suites.cargo_storage import CASES, matrix, summarize


class StorageTests(unittest.TestCase):
    def test_registration_and_boundaries(self):
        self.assertIn("cargo-storage", {entry["id"] for entry in cli.entrypoints()})
        self.assertEqual(set(CASES), {row[0] for row in matrix("smoke")})
        sizes = {row[1] for row in matrix("standard")}
        for threshold in (8192, 65536, 262144, 524288, 1048576):
            self.assertTrue({threshold, threshold + 1} <= sizes)
        with tempfile.TemporaryDirectory() as root:
            for name in ("storage_client", "casita-cargo-storage"):
                (Path(root) / name).touch()
            args = runner.suite_arguments("cargo-storage", Path(root), "smoke", 2)
            self.assertIn("--client", args)
            self.assertIn("--service", args)
            self.assertEqual(args[args.index("--repetitions") + 1], "2")

    def test_checks_and_seeding_are_excluded(self):
        caps = dict(method="GetCapabilities", error=None)
        seed = dict(method="Put", error=None)
        read = dict(method="Get", error=None, bytes=8, outcome="STATUS_PRESENT")
        elapsed = dict(samples_ns=[1000, 10000], wall_ns=10000)
        calls = [caps, seed, read, read]
        result = summarize("hot", 8, 2, 1, elapsed, calls)
        self.assertEqual(result["p95_us"], 10)
        self.assertEqual(result["p50_us"], 1)
        self.assertEqual(result["calls"], [read, read])
        for invalid in (calls[:-1], [caps, read, seed, read],
                        [caps, seed, read, dict(read, outcome="STATUS_MISSING")]):
            with self.assertRaises(ValueError):
                summarize("hot", 8, 2, 1, elapsed, invalid)

    def test_replay_requires_a_matching_seed_and_conflict(self):
        caps = dict(method="GetCapabilities", error=None)
        seed = dict(method="PutIf", key="index/a", error=None, bytes=8, outcome="STATUS_STORED")
        conflict = dict(seed, outcome="STATUS_CONFLICT")
        check = dict(method="Get", error=None)
        elapsed = dict(samples_ns=[1000], wall_ns=1000)
        summarize("replay", 8, 1, 1, elapsed, [caps, seed, conflict, check])
        for invalid in ([caps, seed, seed, check], [caps, conflict, conflict, check],
                        [caps, seed, dict(conflict, key="index/b"), check]):
            with self.assertRaises(ValueError):
                summarize("replay", 8, 1, 1, elapsed, invalid)

    def test_contended_indexes_require_one_winner(self):
        caps = dict(method="GetCapabilities", error=None)
        win = dict(method="PutIf", key="index/a", error=None, bytes=8, outcome="STATUS_STORED")
        lose = dict(win, outcome="STATUS_CONFLICT")
        check = dict(method="Get", error=None)
        elapsed = dict(samples_ns=[1000, 2000], wall_ns=3000)
        for other in (win, dict(lose, key="index/b")):
            with self.assertRaises(ValueError):
                summarize("contended", 8, 2, 1, elapsed, [caps, win, other, check, check])
        summarize("contended", 8, 2, 1, elapsed, [caps, win, lose, check, check])

    def test_remote_uses_its_own_build_and_preserves_boundaries(self):
        from benchmarks.suites.cargo_storage_s3 import matrix as remote_cases
        self.assertIn("cargo-storage-s3", {entry["id"] for entry in cli.entrypoints()})
        self.assertEqual(runner.suite_arguments("cargo-storage-s3", Path("."), "smoke", 2),
                         ["--profile", "smoke", "--repetitions", "2"])
        for case in ("new", "hot"):
            sizes = {size for kind, size, _, _ in remote_cases("standard") if kind == case}
            for threshold in (8192, 65536, 262144, 524288, 1048576):
                self.assertTrue({threshold, threshold + 1} <= sizes)

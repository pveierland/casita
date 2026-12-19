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
        for threshold in (8192, 65536, 262144, 524288):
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

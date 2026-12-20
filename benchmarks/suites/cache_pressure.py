"""Measure checked cache eviction and touch coalescing in a memory repository."""
import argparse
import json
from pathlib import Path
import subprocess


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--profile", choices=["smoke", "standard"], default="standard")
    parser.add_argument("--repetitions", type=int, default=1)
    parser.add_argument("--probe", type=Path)
    args = parser.parse_args(argv)
    if args.repetitions < 1:
        parser.error("expected positive repetitions")
    command = [args.probe] if args.probe else [
        "cargo", "run", "--release", "-p", "casita-cargo-storage",
        "--example", "cache-pressure", "--",
    ]
    counts = [31, 32, 33]
    if args.profile == "standard":
        counts.extend([1023, 1024, 1025, 4096])
    cases = [(count, 32) for count in counts]
    cases.extend((count, count) for count in (127, 128, 129))
    samples = []
    for _ in range(args.repetitions):
        for count, limit in cases:
            result = subprocess.check_output([*command, str(count), str(limit)], text=True)
            samples.append(json.loads(result))
    args.output.write_text(json.dumps({"samples": samples}, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

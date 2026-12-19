"""Run synthetic Cargo worktree comparisons. Keep the three Cargo modules together."""
import argparse
import json
import os
from pathlib import Path
import random
import subprocess
import sys


def cases():
    yield "controls", "providers", ["--providers", "off,local,directory,persistent,launched,unavailable"]
    for command in ("build", "build --release", "check", "test --no-run"):
        yield "work", command.replace(" ", "-"), ["--providers", "off,directory,persistent", "--work", command]
    yield "work", "script", ["--providers", "local,directory,persistent", "--trusted-script"]
    for clients in (1, 2, 4, 8, 16):
        for home in ("private", "shared"):
            for scenario in ("identical", "divergent"):
                yield "parallel", f"{scenario}-{home}-{clients}", [
                    "--clients", str(clients), "--scenario", scenario,
                    *(["--shared-home"] if home == "shared" else [])]
    for size in (0, 65536, 4194304, 16777216):
        yield "payload", f"payload-{size}", ["--payload", str(size), "--providers", "directory,persistent"]
    for count in (31, 32, 33, 127, 128, 129, 255, 256, 257, 272):
        yield "pressure", f"pressure-{count}", ["--libraries", str(count), "--payload", "0"]
    for count in (4095, 4096, 4097):
        yield "large", f"pressure-{count}", ["--libraries", str(count), "--payload", "0"]
    for scenario in ("edit", "read-only", "partial", "replacement", "death", "drop", "cancel"):
        yield "recovery", scenario, ["--scenario", scenario]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cargo", type=Path, required=True)
    parser.add_argument("--service", type=Path, required=True)
    parser.add_argument("--evict", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--groups", default="controls")
    parser.add_argument("--jobs", type=int, default=2)
    parser.add_argument("--repetitions", type=int, default=1)
    args = parser.parse_args()
    groups = set(args.groups.split(","))
    if groups - {group for group, _, _ in cases()}:
        parser.error("unknown group")
    if "recovery" in groups and not args.evict:
        parser.error("recovery requires --evict")
    args.output.mkdir(parents=True)
    runner = Path(__file__).with_name("cargo_worktrees.py")
    pending = [(name, extra) for group, name, extra in cases() if group in groups]
    random.Random(42).shuffle(pending)
    failed = []
    for name, extra in pending:
        command = [sys.executable, runner, "--cargo", args.cargo, "--service", args.service,
                   "--jobs", str(args.jobs), "--trim", "--metrics",
                   "--repetitions", str(args.repetitions), "--output", args.output / f"{name}.json"]
        if "--providers" not in extra:
            command += ["--providers", "persistent"]
        if name == "partial":
            command += ["--evict", args.evict]
        command += extra
        with (args.output / f"{name}.log").open("w") as log:
            print(json.dumps(list(map(os.fspath, command))), file=log, flush=True)
            result = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT)
        print(name, result.returncode, flush=True)
        if result.returncode:
            failed.append(name)
    if failed:
        raise SystemExit(f"failed cases: {failed}")


if __name__ == "__main__":
    main()

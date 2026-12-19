"""Compare local cache services with identical, checked socket workloads."""
import argparse
import json
import math
import os
from pathlib import Path
import resource
import subprocess
import tempfile

from .cargo_worktrees import Provider, sha256


def binaries():
    subprocess.run(["cargo", "build", "--release", "--locked", "-p", "casita-cargo-storage",
                    "--bin", "casita-cargo-storage", "--example", "storage_client"], check=True)
    target = Path(os.environ.get("CARGO_TARGET_DIR", "target")).resolve() / "release"
    return target / "casita-cargo-storage", target / "examples/storage_client"


def cpu():
    times = resource.getrusage(resource.RUSAGE_CHILDREN)
    return times.ru_utime + times.ru_stime


def sample(service, client, case, size, workers, rounds):
    with tempfile.TemporaryDirectory() as temp:
        provider = Provider(Path(temp).resolve(), "persistent", service, metrics=True)
        start = cpu()
        try:
            provider.start()
            result = json.loads(subprocess.check_output([
                client, provider.endpoint, case, str(size), str(workers), str(rounds)]))
        finally:
            provider.stop()
        result["total_cpu_s"] = cpu() - start
        count = workers * rounds
        calls = provider.calls()
        if len(result["samples_ns"]) != count or any(c["error"] for c in calls):
            raise ValueError("incomplete sample")
        # One negotiation, optional seed writes, timed transfers, then
        # one correctness read per timed write.
        if case not in {"read", "hot"}:
            calls = calls[:-count]
        timed = calls[-count:]
        if len(timed) != count or any(c["bytes"] != size for c in timed):
            raise ValueError("inconsistent transfer accounting")
        samples = sorted(result["samples_ns"])
        return dict(case=case, size=size, workers=workers, rounds=rounds,
                    ops_s=count * 1e9 / result["wall_ns"],
                    p95_us=samples[math.ceil(.95 * count) - 1] / 1000,
                    calls=timed, **result)


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--profile", choices=("standard", "smoke"), default="smoke")
    parser.add_argument("--repetitions", type=int, default=1)
    parser.add_argument("--service", type=Path)
    parser.add_argument("--client", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--case", choices=("new", "present", "duplicate", "read", "hot", "index"))
    parser.add_argument("--bytes", type=int, default=4096)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--rounds", type=int, default=10)
    args = parser.parse_args(argv)
    if args.repetitions < 1 or min(args.workers, args.rounds) < 1 or args.bytes < 8:
        parser.error("positive counts and at least eight bytes required")
    if args.client and args.service:
        service, client = args.service, args.client
    else:
        built_service, built_client = binaries()
        service, client = args.service or built_service, args.client or built_client
    cases = [("new", 4096, 4, 2)]
    if args.case:
        cases = [(args.case, args.bytes, args.workers, args.rounds)]
    elif args.profile == "standard":
        cases = [("new", size, workers, 10)
                 for size in (4096, 65536, 65537) for workers in (1, 8, 16, 17)]
    report = dict(service=sha256(service), client=sha256(client),
                  runs=[sample(service, client, *case)
                        for _ in range(args.repetitions) for case in cases])
    if args.output:
        args.output.write_text(json.dumps(report) + "\n")
    else:
        print(json.dumps(report))
    return 0


if __name__ == "__main__":
    main()

"""Compare local cache services with identical, checked socket workloads."""
import argparse
import json
import math
import os
from pathlib import Path
import resource
import subprocess
import tempfile
import threading

from .cargo_worktrees import Provider, monitor, sha256

CASES = ("new", "present", "duplicate", "read", "hot", "index", "mixed", "contended", "replay")


def binaries(*options):
    command = ["cargo", "build", "--release", "-p", "casita-cargo-storage",
               "--bin", "casita-cargo-storage", "--example", "storage_client", *options]
    if Path("Cargo.lock").exists():
        command.append("--locked")
    subprocess.run(command, check=True)
    target = Path(os.environ.get("CARGO_TARGET_DIR", "target")).resolve() / "release"
    return target / "casita-cargo-storage", target / "examples/storage_client"


def cpu():
    times = resource.getrusage(resource.RUSAGE_CHILDREN)
    return times.ru_utime + times.ru_stime


def process_io(pid):
    try:
        lines = Path(f"/proc/{pid}/io").read_text().splitlines()
    except OSError:
        return {}
    return {key.rstrip(":"): int(count) for key, count in map(str.split, lines)}


def summarize(case, size, workers, rounds, result, calls):
    count = workers * rounds
    read = case in {"read", "hot"}
    method = "Get" if read else "PutIf" if case in ("index", "contended", "replay") else "Put"
    # Negotiation, seed writes, timed transfers and one checking read per write.
    seed = {"hot": 1, "read": count, "present": count - count // 10}.get(case, 0)
    seed_method = "Put"
    if case == "replay":
        seed, seed_method = count, "PutIf"
    planned = [method] * count
    if case == "mixed":
        planned = [("Get", "Put", "Get", "PutIf")[i % 4] for i in range(count)]
        seed = planned.count("Get")
    checks = count - planned.count("Get")
    methods = [c["method"] for c in calls]
    start = 1 + seed
    timed = calls[start:start + count]
    if (methods[:start] != ["GetCapabilities"] + [seed_method] * seed
            or sorted(methods[start:start + count]) != sorted(planned)
            or methods[start + count:] != ["Get"] * checks
            or any(c["error"] for c in calls) or len(result["samples_ns"]) != count):
        raise ValueError("incomplete sample")
    if case == "replay":
        seeded = calls[1:start]
        if (any(c["outcome"] != "STATUS_STORED" or c["bytes"] != size for c in seeded)
                or len({c["key"] for c in seeded}) != count
                or sorted(c["key"] for c in seeded) != sorted(c["key"] for c in timed)):
            raise ValueError("replay requires a successful create for each timed key")
    if case == "contended":
        winners = [call["key"] for call in timed if call["outcome"] == "STATUS_STORED"]
        if len(winners) != rounds or len(set(winners)) != rounds:
            raise ValueError("expected one winning create per index")
        if set(winners) != {call["key"] for call in timed}:
            raise ValueError("index without a winner")
    for call in timed:
        expected = "STATUS_PRESENT" if call["method"] == "Get" else "STATUS_STORED"
        if case == "replay" or (case == "contended" and call["outcome"] == "STATUS_CONFLICT"):
            expected = "STATUS_CONFLICT"
        if call["bytes"] != size or call["outcome"] != expected:
            raise ValueError("inconsistent transfer accounting")
    samples = sorted(result["samples_ns"])
    latency = {f"p{p}_us": samples[math.ceil(p * count / 100) - 1] / 1000 for p in (50, 95, 99)}
    rate = count * 1e9 / result["wall_ns"]
    return dict(case=case, size=size, workers=workers, rounds=rounds, calls=timed,
                ops_s=rate, bytes_s=rate * size, **latency, **result)


def sample(service, client, case, size, workers, rounds, repository_parent, *, repository_args=None, env=None, client_args=()):
    # Keep the socket path below sockaddr_un even with a deep runner TMPDIR.
    short = "/tmp" if len(os.fsencode(tempfile.gettempdir())) > 74 else None
    with tempfile.TemporaryDirectory(dir=short) as temp, \
            tempfile.TemporaryDirectory(dir=repository_parent or temp) as repo:
        provider = Provider(Path(temp).resolve(), "persistent", service, metrics=True)
        provider.repo = Path(repo).resolve() / "repository"
        usage = {"cargo": {}, "service": {}}
        start = cpu()
        try:
            provider.start(repository_args=repository_args, env=env)
            before = process_io(provider.process.pid)
            done = threading.Event()
            sampler = threading.Thread(target=monitor, args=(done, None, provider, usage))
            sampler.start()
            try:
                result = json.loads(subprocess.check_output([
                    client, provider.endpoint, case, str(size), str(workers), str(rounds), *client_args]))
            finally:
                done.set()
                sampler.join()
            after = process_io(provider.process.pid)
        finally:
            provider.stop()
        result["lifecycle"] = provider.events
        result["total_cpu_s"] = cpu() - start
        result["service_io"] = {k: after[k] - before[k] for k in before.keys() & after.keys()}
        result["service_usage"] = usage["service"]
        result["same_device"] = os.stat(temp).st_dev == os.stat(repo).st_dev
        return summarize(case, size, workers, rounds, result, provider.calls())


def matrix(profile):
    if profile == "smoke":
        return [(case, 4096, 2, 2) for case in CASES]
    cases = [(case, 4096, workers, 10)
             for case in CASES for workers in (1, 4, 16, 17)]
    cases.extend((case, size, 4, 16) for case in ("index", "replay") for size in (65536, 65537))
    cases.extend(("mixed", 4096, workers, 128) for workers in (3, 8))
    cases.extend(("hot", 4096, workers, 64) for workers in (16, 17, 32))
    cases.extend((case, size, 8, 16) for case in ("duplicate", "new")
                 for size in (65536, 65537, 262144, 262145))
    cases.extend((case, size, 1, 10) for case in ("new", "hot")
                 for size in (8192, 8193, 65536, 65537, 262144, 262145, 524288, 524289, 1048576, 1048577, 4194304))
    return cases


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--profile", choices=("standard", "smoke"), default="smoke")
    parser.add_argument("--repetitions", type=int, default=1)
    parser.add_argument("--service", type=Path)
    parser.add_argument("--client", type=Path)
    parser.add_argument("--repository-parent", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--case", choices=CASES)
    parser.add_argument("--bytes", type=int, default=4096)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--rounds", type=int, default=10)
    args = parser.parse_args(argv)
    if min(args.repetitions, args.workers, args.rounds) < 1 or args.bytes < 8:
        parser.error("positive counts and at least eight bytes required")
    if args.client and args.service:
        service, client = args.service, args.client
    else:
        built_service, built_client = binaries()
        service, client = args.service or built_service, args.client or built_client
    cases = matrix(args.profile)
    if args.case:
        cases = [(args.case, args.bytes, args.workers, args.rounds)]
    report = dict(service=sha256(service), client=sha256(client),
                  runs=[sample(service, client, *case, args.repository_parent)
                        for _ in range(args.repetitions) for case in cases])
    if args.output:
        args.output.write_text(json.dumps(report) + "\n")
    else:
        print(json.dumps(report))
    return 0


if __name__ == "__main__":
    main()

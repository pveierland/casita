"""Checked Cargo Connect transfers over an isolated loopback RustFS backend."""

import argparse
from contextlib import closing
import json
from pathlib import Path
import subprocess
import tempfile

from .cargo_storage import binaries, sample, sha256
from .cargo_worktrees import Provider, invoke, project, registry
from .pack.s3_gc import Rustfs
from .transfer.s3_path import create_rustfs_bucket

BUCKET = "cargo-storage-benchmark"
REQUEST_MS = 2000
PREFETCH_MS = 5000


def matrix(profile):
    if profile == "smoke":
        return [(case, 4096, 1, 2) for case in ("new", "hot", "index")]
    cases = [(case, 4096, workers, 5)
             for case in ("new", "read", "hot", "index") for workers in (1, 2)]
    cases.extend((case, size, 1, 3) for case in ("new", "hot")
                 for size in (8192, 8193, 65536, 65537, 262144, 262145, 524288, 524289, 1048576, 1048577))
    return cases


def environment(fixture):
    # Restrict the service and independent audit to the disposable bucket.
    return dict(AWS_ACCESS_KEY_ID="minio", AWS_SECRET_ACCESS_KEY="minio123",
                AWS_REGION="us-east-1", AWS_DEFAULT_REGION="us-east-1",
                AWS_ENDPOINT_URL=fixture.endpoint, AWS_ALLOW_HTTP="true",
                AWS_EC2_METADATA_DISABLED="true", AWS_CONFIG_FILE="/dev/null",
                AWS_SHARED_CREDENTIALS_FILE="/dev/null", NO_PROXY="127.0.0.1")


def cargo_replay(service, cargo, fixture, root, request_ms):
    """Build in two fresh homes with a service restart at the same socket."""
    (root / "registry").mkdir()
    project(root / "fixture", registry(root / "registry", 1, 64))
    command = ("build --config storage.build-cache-wait=180 "
               f"--config storage.request-timeout-ms={request_ms} "
               f"--config storage.prefetch-timeout-ms={PREFETCH_MS}")
    args = argparse.Namespace(cargo=cargo, work=command, jobs=1, trim=True,
                              metrics=True, trusted_script=False, libraries=1)
    provider = Provider(root, "persistent", service, metrics=True)
    rows = []
    for label in ("publisher", "consumer"):
        try:
            provider.start(
                "--max-timeout-ms", str(request_ms),
                repository_args=["--s3-bucket", BUCKET, "--s3-prefix", "builds", "--s3-writer", label],
                env=environment(fixture),
            )
            rows.append(invoke(args, provider, label, label))
        finally:
            provider.stop()
    if [row["libraries"] for row in rows] != [1, 0]:
        raise ValueError(f"unexpected dependency compilation counts: {rows}")
    for row, outcome in zip(rows, ("STATUS_STORED", "STATUS_PRESENT")):
        calls = row["calls"]
        if (row["commands"].count("app") != 1 or row["pending"] or
                any(call["error"] for call in calls) or
                not any(call["outcome"] == outcome for call in calls)):
            raise ValueError(f"incomplete Cargo storage replay: {row}")
    published = {call["key"] for call in rows[0]["calls"]
                 if call["method"] == "PutIf" and call["outcome"] == "STATUS_STORED"}
    fetched = {call["key"] for call in rows[1]["calls"]
               if call["method"] == "Get" and call["outcome"] == "STATUS_PRESENT"}
    stored = {call["key"] for call in rows[0]["calls"] if call["outcome"] == "STATUS_STORED"}
    if not published or not stored.issubset(fetched):
        raise ValueError("consumer did not fetch the complete publication")
    return dict(cargo=sha256(cargo), builds=rows, lifecycle=provider.events)


def measure(service, client, fixture, case, number, request_ms):
    env = environment(fixture)
    options = ["--s3-bucket", BUCKET, "--s3-prefix", f"sample-{number}", "--s3-writer"]
    run = sample(service, client, *case, None, env=env,
                 repository_args=[*options, "worker", "--max-timeout-ms", str(request_ms)],
                 client_args=("--timeout-ms", str(request_ms)))
    run.pop("same_device")
    report = json.loads(subprocess.check_output([service, *options, "audit", "health"], env=env))
    kind, size, workers, rounds = case
    expected = 1 if kind == "hot" else workers * rounds
    if not report["healthy"] or report["entries"] != expected or report["logical_bytes"] != size * expected:
        raise ValueError(f"unexpected remote state after restart: {report}")
    return dict(run, audit=report)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=("smoke", "standard"), default="smoke")
    parser.add_argument("--repetitions", type=int, default=1)
    parser.add_argument("--service", type=Path)
    parser.add_argument("--client", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--cargo", type=Path, help="also verify -Zbuild-cache across fresh homes")
    parser.add_argument("--request-timeout-ms", type=int, default=REQUEST_MS)
    args = parser.parse_args(argv)
    if not 1 <= args.request_timeout_ms <= 5000:
        parser.error("request timeout must be between 1 and 5000 ms")
    if args.repetitions < 1 or bool(args.service) != bool(args.client):
        parser.error("positive repetitions and either both binary paths or neither are required")
    service, client = ((args.service.resolve(), args.client.resolve()) if args.service
                       else binaries("--features", "s3"))
    cases = matrix(args.profile) * args.repetitions
    with tempfile.TemporaryDirectory() as temp, closing(Rustfs(Path(temp) / "store")) as fixture:
        create_rustfs_bucket(fixture.endpoint, BUCKET)
        replay = None
        if args.cargo:
            replay = cargo_replay(service, args.cargo.resolve(), fixture, Path(temp), args.request_timeout_ms)
        runs = [measure(service, client, fixture, case, i, args.request_timeout_ms)
                for i, case in enumerate(cases)]
    report = json.dumps(dict(service=sha256(service), client=sha256(client),
                             backend="loopback-rustfs", runs=runs, replay=replay,
                             request_ms=args.request_timeout_ms, prefetch_ms=PREFETCH_MS))
    if args.output:
        args.output.write_text(report + "\n")
    else:
        print(report)
    return 0


if __name__ == "__main__":
    main()

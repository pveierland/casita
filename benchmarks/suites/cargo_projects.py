"""Qualify locked source snapshots against a pre-populated local crate registry."""

from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import json
import math
import os
from pathlib import Path
import re
import resource
import shutil
import subprocess
import tempfile
import time

if __package__:
    from .cargo_worktrees import Provider, disk, sha256
    from .cargo_sources import probe
else:
    from cargo_worktrees import Provider, disk, sha256
    from cargo_sources import probe


# The executable must link this crate from its own build directory.
PROJECTS = {
    "smoke": ("smoke", "smoke"),
    "cargo": ("cargo", "cargo"),
    "casita": ("casita-cargo-storage", "casita"),
    "pulldown-cmark": ("pulldown-cmark", "pulldown_cmark"),
}


def tree_digest(root):
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            value = "symlink:" + os.readlink(path)
        elif path.is_file():
            value = sha256(path)
        else:
            continue
        digest.update(os.fsencode(path.relative_to(root)) + b"\0")
        digest.update(os.fsencode(value) + b"\0")
    return digest.hexdigest()


def verify(name, binary, root):
    if name == "smoke":
        if subprocess.check_output([binary], text=True).strip() != str(root):
            raise RuntimeError("wrong linked path")
    elif name == "cargo":
        result = subprocess.check_output(
            [binary, "metadata", "--offline", "--locked", "--format-version=1", "--no-deps"],
            cwd=root,
        )
        assert any(p["name"] == "cargo" for p in json.loads(result)["packages"])
    elif name == "casita":
        with tempfile.TemporaryDirectory() as temp:
            service = Provider(Path(temp).resolve(), "persistent", binary)
            try:
                service.start()
                assert service.endpoint.is_socket()
            finally:
                service.stop()
    else:
        output = subprocess.check_output([binary], input=b"# Qualification\n\n*linked*\n")
        assert output == b"<h1>Qualification</h1>\n<p><em>linked</em></p>\n", output


def service_traffic(calls, elapsed):
    """Measure completed server calls over build time, including failed attempts."""
    methods = {}
    for method in sorted({call["method"] for call in calls}):
        rows = [call for call in calls if call["method"] == method]
        times = sorted(row["elapsed_us"] for row in rows)
        if times[0] < 0:
            raise ValueError("negative service duration")
        latency = {f"p{p}_us": times[math.ceil(len(times) * p / 100) - 1]
                   for p in (50, 95, 99)}
        success = [row for row in rows
                   if not row["error"] and row["outcome"] in ("STATUS_STORED", "STATUS_PRESENT")]
        methods[method] = dict(
            attempts=len(rows), attempts_s=len(rows) / elapsed,
            transfers=len(success), transfer_bytes_s=sum(row["bytes"] for row in success) / elapsed,
            errors=Counter(row["error"] for row in rows if row["error"]),
            outcomes=Counter(row["outcome"] for row in rows),
            max_us=times[-1], **latency)
    return methods


def build(args, provider, phase):
    binary, library = PROJECTS[args.project]
    work = provider.root / ("producer" if phase == "producer" else "consumer")
    root = work / "source"
    if phase != "warm":
        shutil.copytree(args.source, root, symlinks=True)
    home = work / "home"
    target = work / "target"
    env = {k: v for k, v in os.environ.items() if not k.startswith(("CARGO_", "RUSTC_WRAPPER", "RUSTFLAGS"))}
    env.update(CARGO_HOME=str(home), CARGO_TARGET_DIR=str(target), CARGO_INCREMENTAL="0",
               CARGO_PROFILE_DEV_DEBUG="0", CFG_OMIT_GIT_HASH="1", CARGO_TERM_COLOR="never",
               CARGO_LOG="cargo::shared_storage=debug", CARGO_NET_RETRY="0")
    provider.configure(home, env)
    if args.git_db and phase != "warm":
        shutil.copytree(args.git_db, home / "git" / "db")
    cmd = [args.cargo, "build", "--locked", "-v", f"-j{args.jobs}", "-p", binary,
           "--bin", binary]
    if args.project != "smoke":
        cmd.extend(["--config", 'profile.dev.trim-paths="all"'])
    if args.mode != "off":
        cmd.append("-Zbuild-cache")
    if args.publication_wait and phase == "producer":
        cmd.extend(["--config", f"storage.build-cache-wait={args.publication_wait}"])
    before = len(provider.calls())
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    start = time.monotonic()
    result = subprocess.run(cmd, env=env, cwd=root, capture_output=True, text=True)
    elapsed = time.monotonic() - start
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    if result.returncode:
        raise RuntimeError(result.stderr[-5000:])
    commands = [line for line in result.stderr.splitlines() if "Running `" in line and "--crate-name " in line]
    if phase == "warm":
        assert not commands, commands
    else:
        extern = f"--extern {library}={target}/debug/"
        assert any(extern in line and f"/lib{library}-" in line and "--crate-type bin" in line
                   for line in commands), extern
    calls = provider.calls()[before:]
    output = target / "debug" / binary
    verify(args.project, output, root)
    pending = len(list(home.glob("storage/*/.outbox/*/*.json")))
    if args.publication_wait and phase == "producer":
        if pending or not any("storage flush" in line and "unqueued=0" in line
                              for line in result.stderr.splitlines()):
            raise RuntimeError("expected a completed publication from a client supporting storage.build-cache-wait")
    return dict(phase=phase, wall_s=elapsed, child_cpu_s=after.ru_utime + after.ru_stime - usage.ru_utime - usage.ru_stime,
                rustc=len(commands), executable=sha256(output), disk=disk(work), repository=disk(provider.repo),
                compiler_hits=sum(map(int, re.findall(r"compiler_hits=(\d+)", result.stderr))),
                compiler_misses=sum(map(int, re.findall(r"compiler_misses=(\d+)", result.stderr))),
                pending=pending,
                service_traffic=service_traffic(calls, elapsed),
                methods=Counter(call["method"] for call in calls),
                bytes=sum(call["bytes"] for call in calls),
                outcomes=Counter(call["outcome"] for call in calls),
                flush=[line for line in result.stderr.splitlines() if "storage flush" in line])


def fixture(args, root):
    args.source = root / "fixture"
    args.source.mkdir()
    (args.source / "src").mkdir()
    (args.source / "Cargo.toml").write_text('[workspace]\n[package]\nname="smoke"\nversion="0.1.0"\nedition="2021"\n')
    (args.source / "src/lib.rs").write_text('pub fn path() -> &\'static str { env!("CARGO_MANIFEST_DIR") }')
    (args.source / "src/main.rs").write_text('fn main() { println!("{}", smoke::path()); }')
    (args.source / "Cargo.lock").write_text('version = 3\n[[package]]\nname = "smoke"\nversion = "0.1.0"\n')
    args.registry = root / "local"
    (args.registry / "index").mkdir(parents=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cargo", type=Path, default=Path(shutil.which("cargo")))
    parser.add_argument("--repetitions", type=int, default=1)
    parser.add_argument("--profile", choices=["smoke", "standard"], default="smoke")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--source-recovery", action="store_true")
    parser.add_argument("--service", type=Path)
    parser.add_argument("--git-db", type=Path, help="local Cargo git/db snapshot if needed by the lockfile")
    parser.add_argument("--registry", type=Path)
    parser.add_argument("--source", type=Path, help="clean project snapshot including Cargo.lock")
    parser.add_argument("--project", choices=PROJECTS, default="smoke")
    parser.add_argument("--mode", choices=["off", "local", "directory", "persistent", "launched", "unavailable"], default="off")
    parser.add_argument("--jobs", type=int, default=4)
    parser.add_argument("--publication-wait", type=int, metavar="SECONDS",
                        help="require completed producer publication before removing its home")
    args = parser.parse_args(argv)
    if args.publication_wait is not None:
        if args.source_recovery or args.mode not in ("directory", "persistent", "launched"):
            parser.error("--publication-wait needs a writable build cache provider")
        if not 1 <= args.publication_wait <= 300:
            parser.error("--publication-wait must be between 1 and 300 seconds")
    args.cargo = args.cargo.absolute()
    if args.service:
        args.service = args.service.resolve(strict=True)
    elif args.mode in ("persistent", "launched"):
        parser.error("this mode requires --service")
    if args.repetitions < 1:
        parser.error("positive repetition count required")
    if args.source_recovery:
        if not args.service:
            parser.error("supply an instrumented service")
        results = [probe(args.cargo, args.service) for _ in range(args.repetitions)]
    elif args.project != "smoke" and (not args.source or not args.registry or
            not (args.source / "Cargo.lock").is_file() or not (args.registry / "index").is_dir()):
        parser.error("supply locked sources and a local registry")
    else:
        results = [sample_project(args) for _ in range(args.repetitions)]
    report = json.dumps(results[0] if len(results) == 1 else results, sort_keys=True)
    if args.output:
        args.output.write_text(report + "\n")
    else:
        print(report)
    return 0


def sample_project(args):
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp).resolve()
        if args.project == "smoke":
            fixture(args, root)
        (root / "registry").symlink_to(args.registry.resolve(strict=True))
        provider = Provider(root, args.mode, args.service, metrics=True)
        sample = dict(project=args.project, source=tree_digest(args.source), lock=sha256(args.source / "Cargo.lock"),
                      mode=args.mode, jobs=args.jobs, publication_wait=args.publication_wait,
                      cargo=sha256(args.cargo),
                      service=sha256(args.service) if args.service else None, phases=[])
        try:
            provider.start()
            sample["phases"].append(build(args, provider, "producer"))
            provider.stop()
            shutil.rmtree(root / "producer")
            provider.start()
            sample["phases"].append(build(args, provider, "consumer"))
            sample["phases"].append(build(args, provider, "warm"))
        finally:
            provider.stop()
        sample["events"] = provider.events
        return sample


if __name__ == "__main__":
    main()

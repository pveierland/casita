"""Build private Cargo worktrees against locked, locally supplied sources."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import gzip
import hashlib
import io
import json
import os
from pathlib import Path

if __package__:
    from .cargo_faults import interrupted
else:
    from cargo_faults import interrupted
import random
import re
import resource
import shutil
import signal
import socket
import statistics
import threading
import subprocess
import tarfile
import tempfile
import time

PROVIDERS = ("off", "local", "directory", "persistent", "launched", "unavailable")


def write(path, content):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)


def sha256(path):
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def registry(root, count, size):
    """A local registry keeps socket access enabled while isolating source recovery."""
    packages = [f"pressure{i:03}" for i in range(count)]
    for i, name in enumerate(packages):
        archive = root / f"{name}-0.1.0.crate"
        source = (f'pub static PAYLOAD: [u8;{size}] = [19;{size}];\n'
                  f'pub fn value() -> usize {{ {i} }}\n'
                  'pub fn input() -> &\'static str { env!("LIB_INPUT") }\n')
        manifest = f'[package]\nname="{name}"\nversion="0.1.0"\nedition="2021"\n'
        with gzip.GzipFile(archive, "wb", mtime=0) as stream, tarfile.open(fileobj=stream, mode="w") as tar:
            for path, body in [("src/lib.rs", source), ("Cargo.toml", manifest)]:
                entry = tarfile.TarInfo(f"{name}-0.1.0/{path}")
                entry.size = len(body.encode())
                entry.mtime = 1000000000
                tar.addfile(entry, io.BytesIO(body.encode()))
        index = dict(name=name, vers="0.1.0", deps=[], features={}, cksum=sha256(archive), yanked=False)
        write(root / "index/pr/es" / name, json.dumps(index) + "\n")
    return packages


def project(path, packages, trusted=False):
    if trusted:
        write(path / "Cargo.toml", '[workspace]\nmembers=["app"]\nresolver="3"\n')
        path = path / "app"
        write(path / "build.rs", '''fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
    std::fs::write(out.join("answer"), "trusted").unwrap();
}
''')
    dependencies = "".join(f'{name}="=0.1.0"\n' for name in packages)
    # Keep an isolated fixture under the benchmark runner's workspace.
    workspace = "" if (path.parent / "Cargo.toml").is_file() else "[workspace]\n"
    write(path / "Cargo.toml", workspace + '[package]\nname="app"\nversion="0.1.0"\nedition="2021"\n[dependencies]\n' + dependencies)
    calls = "".join(f'println!("{{}} {{}}", {name}::value(), {name}::input());\n' for name in packages)
    if trusted:
        calls += 'assert_eq!(include_str!(concat!(env!("OUT_DIR"), "/answer")), "trusted");\n'
    write(path / "src/main.rs", 'fn main(){\n' + calls +
          'println!("{} {}", env!("CARGO_MANIFEST_DIR"), env!("APP_MARKER"));\n}\n')


def disk(root):
    seen = set()
    logical = allocated = 0
    for path in root.rglob("*"):
        try:
            stat = path.lstat()
        except FileNotFoundError:
            continue
        key = (stat.st_dev, stat.st_ino)
        if key not in seen:
            seen.add(key)
            logical += stat.st_size
            allocated += 512 * stat.st_blocks
    return dict(logical=logical, allocated=allocated)


class Provider:
    def __init__(self, root, mode, service, metrics=False):
        self.root = root
        self.mode = mode
        self.service = service
        self.endpoint = root / "store.sock"
        self.repo = root / "repo"
        self.process = None
        self.events = []
        self.metrics = root / 'calls.jsonl' if metrics else None

    def metrics_args(self):
        return ["--metrics", str(self.metrics)] if self.metrics else []

    def calls(self):
        if self.metrics and self.metrics.exists():
            return [json.loads(line) for line in self.metrics.read_text().splitlines()]
        return []

    def start(self, *args, repository_args=None, env=None):
        if self.mode != "persistent":
            return
        start = time.monotonic()
        if repository_args is None:
            repository_args = ["--repository", self.repo]
        self.process = subprocess.Popen([self.service, "--endpoint", self.endpoint,
                                         *repository_args, *self.metrics_args(), *args], env=env)

        while not self.endpoint.exists():
            if self.process.poll() is not None or time.monotonic() - start > 10:
                raise RuntimeError("service failed to start")
            time.sleep(.002)
        self.events.append(dict(start_ms=(time.monotonic() - start) * 1000))

    def configure(self, home, env):
        config = f'[source.crates-io]\nreplace-with="fixture"\n[source.fixture]\nlocal-registry={json.dumps(str(self.root / "registry"))}\n'
        if self.mode == "directory":
            env["CARGO_STORAGE_DIR"] = str(self.repo)
        if self.mode in ("persistent", "unavailable"):
            env["CARGO_STORAGE_ENDPOINT"] = str(self.endpoint)
        if self.mode == "launched":
            command = [str(self.service), "--repository", str(self.repo), *self.metrics_args()]
            config += (f'[storage]\nprovider="fixture"\n[storage.providers.fixture]\n'
                       f'endpoint={json.dumps(str(self.endpoint))}\ncommand={json.dumps(command)}\n')
        if not (home / "config.toml").exists():
            write(home / "config.toml", config)

    def stop(self):
        start = time.monotonic()
        if self.process is not None:
            self.process.terminate()
            if self.process.wait(timeout=10):
                raise RuntimeError("service terminated abnormally")
            self.process = None
        elif self.mode == "launched" and self.endpoint.exists():
            import struct
            with socket.socket(socket.AF_UNIX) as connection:
                connection.connect(str(self.endpoint))
                pid, _, _ = struct.unpack("3i", connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
            if not Path(f"/proc/{pid}/exe").samefile(self.service):
                raise RuntimeError("unexpected service owner")
            os.kill(pid, signal.SIGTERM)
            while self.endpoint.exists():
                if time.monotonic() - start > 10:
                    raise RuntimeError("service failed to stop")
                time.sleep(.002)
        else:
            return
        self.events.append(dict(stop_ms=(time.monotonic() - start) * 1000))


def sample_process(pid, samples):
    if not pid:
        return
    try:
        path = Path(f"/proc/{pid}")
        fields = (path / "stat").read_text().rsplit(")", 1)[1].split()
        cpu = (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")
        rss = int(fields[21]) * os.sysconf("SC_PAGESIZE")
        descriptors = len(os.listdir(path / "fd"))
    except (OSError, IndexError, ValueError):
        return
    samples.setdefault("start_cpu_s", cpu)
    samples["cpu_s"] = cpu - samples["start_cpu_s"]
    samples["peak_rss"] = max(samples.get("peak_rss", 0), rss)
    samples["peak_fds"] = max(samples.get("peak_fds", 0), descriptors)


def monitor(done, client, provider, samples):
    while not done.is_set():
        sample_process(client, samples["cargo"])
        if provider.process:
            sample_process(provider.process.pid, samples["service"])
        done.wait(.01)


def summary(samples):
    groups = {}
    for sample in samples:
        for row in sample["rows"]:
            key = sample["provider"] + "/" + row["phase"]
            groups.setdefault(key, []).append(row["wall_ms"])
    return {key: dict(n=len(values), median_ms=statistics.median(values),
                      p95_ms=sorted(values)[(95 * len(values) - 1) // 100],
                      stdev_ms=statistics.pstdev(values))
            for key, values in groups.items()}


def invoke(args, provider, label, phase, variant="alpha", shared_home=False, barrier=None, cancel=None):
    root = provider.root
    work = root / label
    app = work / "app"
    home = (root if shared_home else work) / "home"
    target = work / "target"
    env = {k: v for k, v in os.environ.items() if not k.startswith(("CARGO_", "RUSTFLAGS", "RUSTC_WRAPPER"))}
    env.update(CARGO_HOME=str(home), CARGO_TARGET_DIR=str(target), CARGO_BUILD_BUILD_DIR=str(work / "build"),
               LIB_INPUT=variant, APP_MARKER=label, CARGO_INCREMENTAL="0", CARGO_TERM_COLOR="never")
    provider.configure(home, env)
    if not app.exists():
        shutil.copytree(root / "fixture", app)
        subprocess.run([args.cargo, "generate-lockfile"], cwd=app, env=env, check=True, capture_output=True)
    cmd = [args.cargo, *args.work.split(), "--locked", "-v", f"-j{args.jobs}"]
    if provider.mode != "off":
        cmd += ["-Zbuild-cache"]
        if args.trusted_script:
            cmd += ["-Zbuild-cache-script=app"]
    if args.trim:
        cmd += ["--config", 'profile.dev.trim-paths="all"', "--config", 'profile.release.trim-paths="all"']
    if args.metrics:
        env["CARGO_LOG"] = "cargo::shared_storage::tier::persistence=debug"
    offset = 0 if barrier else len(provider.calls())
    if barrier:
        barrier.wait(timeout=60)
    samples = dict(cargo={}, service={})
    done = threading.Event()
    before = resource.getrusage(resource.RUSAGE_CHILDREN)
    start = time.monotonic()
    with subprocess.Popen(cmd, cwd=app, env=env, stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL if cancel is not None else subprocess.PIPE, text=True) as proc:
        thread = threading.Thread(target=monitor, args=(done, proc.pid, provider, samples))
        thread.start()
        try:
            if cancel is not None:
                if not cancel.wait(timeout=10):
                    proc.kill()
                    raise RuntimeError("index publication never started")
                proc.kill()
                proc.wait()
                return dict(label=label, phase=phase, wall_ms=1000 * (time.monotonic() - start),
                            cancelled=True)
            _, stderr = proc.communicate(timeout=300)
        except subprocess.TimeoutExpired:
            proc.kill()
            raise
        finally:
            done.set()
            thread.join()
    elapsed = 1000 * (time.monotonic() - start)
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    if proc.returncode:
        raise RuntimeError(stderr[-4000:])
    commands = re.findall(r"Running `[^\n]*?rustc --crate-name (\w+)", stderr)
    if phase == "noop" and commands:
        raise RuntimeError(f"unexpected compilation: {commands}")
    if args.work.startswith("build"):
        binary = target / ("release" if "--release" in args.work else "debug") / "app"
        output = subprocess.check_output([binary], text=True).splitlines()
        if args.trusted_script:
            app = app / "app"
        expected = [f"{i} {variant}" for i in range(args.libraries)] + [f"{app} {label}"]
        if output != expected:
            raise RuntimeError(f"wrong linked values or checkout path: {output}")
    calls = [] if barrier else provider.calls()[offset:]
    return dict(label=label, phase=phase, wall_ms=elapsed, commands=commands,
                resources=samples, calls=calls,
                flush=[line for line in stderr.splitlines() if "storage flush" in line],
                verified_bytes=sum(row["bytes"] for row in calls
                                   if row["outcome"] in ("STATUS_STORED", "STATUS_PRESENT")),
                libraries=sum(name.startswith("pressure") for name in commands),
                cpu_s=None if barrier else after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime,
                pending=len(list(home.glob("storage/v2/.outbox/*/*.json"))),
                storage=disk(root), repository=disk(provider.repo))


def simultaneous(args, provider):
    barrier = threading.Barrier(args.clients)
    if args.shared_home:
        provider.configure(provider.root / "home", {})
    inputs = [f"input-{i}" if args.scenario == "divergent" else "alpha"
              for i in range(args.clients)]
    with ThreadPoolExecutor(max_workers=args.clients) as pool:
        writers = [pool.submit(invoke, args, provider, f"writer-{i}", "concurrent",
                               variant, args.shared_home, barrier)
                   for i, variant in enumerate(inputs)]
        rows = [writer.result() for writer in writers]
    for i, variant in enumerate(inputs):
        if rows[i]["pending"]:
            rows.append(invoke(args, provider, f"writer-{i}", "replay", variant, args.shared_home))
    for i, variant in enumerate(dict.fromkeys(inputs)):
        restored = invoke(args, provider, f"reader-{i}", "restored", variant)
        if args.require_hit and restored["libraries"]:
            raise RuntimeError(f"concurrent publication missing for {variant}")
        rows.append(restored)
    return dict(provider=provider.mode, rows=rows, calls=provider.calls())


def recovery(args, provider):
    scenario = args.scenario
    if scenario in ("drop", "cancel", "replacement"):
        with interrupted(provider, scenario) as committed:
            cancel = committed if scenario == "cancel" else None
            rows = [invoke(args, provider, "writer", "interrupted", cancel=cancel)]
        if scenario == "replacement" and not rows[0]["pending"]:
            raise RuntimeError("expected a pending upload after the lost response")
        if scenario == "replacement":
            # Keep exactly the same endpoint path after replacing the repository.
            provider.stop()
            provider.endpoint = provider.root / "proxy.sock"
    else:
        rows = [invoke(args, provider, "writer", "cold")]
        if rows[0]["pending"]:
            rows.append(invoke(args, provider, "writer", "replay"))
    if scenario == "death":
        provider.process.kill()
        provider.process.wait(timeout=10)
        provider.process = None
        provider.endpoint.unlink(missing_ok=True)
    else:
        provider.stop()
    if scenario == "partial":
        key = next(call["key"] for call in provider.calls()
                   if call["key"].startswith("object/") and call["outcome"] == "STATUS_STORED")
        subprocess.run([args.evict, provider.repo, key.split("/")[1]], check=True)
    if scenario == "replacement":
        provider.repo.rename(provider.root / "old")
    provider.start(*(["--read-only"] if scenario == "read-only" else []))
    if scenario == "replacement":
        replay = invoke(args, provider, "writer", "noop")
        if any(call["method"].startswith("Put") for call in replay["calls"]):
            raise RuntimeError("replayed uploads into a replacement repository")
        rows.append(replay)
    if scenario == "edit":
        rows.append(invoke(args, provider, "writer", "edit", "beta"))
        rows.append(invoke(args, provider, "writer", "revert"))
    consumer = invoke(args, provider, "reader", "restored")
    rows.append(consumer)
    if scenario in ("replacement", "partial") and not consumer["libraries"]:
        raise RuntimeError("expected an incomplete cache entry to require compilation")
    if scenario == "read-only":
        changed = invoke(args, provider, "changed", "edited", "beta")
        if not changed["libraries"] or any(row["method"].startswith("Put") for row in changed["calls"]):
            raise RuntimeError("read-only service received writes or supplied stale data")
        rows.append(changed)
    if scenario not in ("replacement", "partial") and args.require_hit and consumer["libraries"]:
        raise RuntimeError("failed to restore committed variant")
    return dict(provider=provider.mode, rows=rows, lifetime=provider.events)


def sample(args, mode):
    with tempfile.TemporaryDirectory(prefix="cw-") as tmp:
        root = Path(tmp).resolve()
        registry_dir = root / "registry"
        registry_dir.mkdir()
        project(root / "fixture", registry(registry_dir, args.libraries, args.payload), args.trusted_script)
        provider = Provider(root, mode, args.service, args.metrics)
        try:
            provider.start()
            if args.scenario in ("identical", "divergent"):
                return simultaneous(args, provider)
            if args.scenario != "restart":
                return recovery(args, provider)
            rows = [invoke(args, provider, "producer", "cold")]
            if rows[0]["libraries"] != args.libraries:
                raise RuntimeError("incomplete cold build")
            provider.stop()
            shutil.rmtree(root / "producer")
            provider.start()
            rows.append(invoke(args, provider, "consumer", "restored"))
            rows.append(invoke(args, provider, "consumer", "noop"))
            if args.require_hit and mode in ("directory", "persistent", "launched") and rows[1]["libraries"]:
                raise RuntimeError(f"failed to restore {mode}: {rows}")
        finally:
            provider.stop()
        return dict(provider=mode, rows=rows, lifetime=provider.events)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=["smoke", "standard"], default="smoke")
    parser.add_argument("--cargo", type=Path, default=Path(shutil.which("cargo")))
    parser.add_argument("--scenario", choices=["restart", "identical", "divergent", "edit",
                        "read-only", "partial", "replacement", "death", "drop", "cancel"], default="restart")
    parser.add_argument("--shared-home", action="store_true")
    parser.add_argument("--clients", type=int, choices=[1, 2, 4, 8, 16], default=2)
    parser.add_argument("--evict", type=Path)
    parser.add_argument("--trusted-script", action="store_true")
    parser.add_argument("--metrics", action="store_true")
    parser.add_argument("--service", type=Path)
    parser.add_argument("--providers", default="off")
    parser.add_argument("--jobs", type=int, default=1)
    parser.add_argument("--libraries", type=int, default=1)
    parser.add_argument("--payload", type=int, default=65536)
    parser.add_argument("--repetitions", type=int, default=1)
    parser.add_argument("--trim", action="store_true")
    parser.add_argument("--require-hit", action="store_true")
    parser.add_argument("--work", choices=["build", "build --release", "check", "test --no-run"], default="build")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    args.cargo = args.cargo.absolute()
    modes = args.providers.split(",")
    if not set(modes) <= set(PROVIDERS) or min(args.libraries, args.jobs, args.repetitions) < 1:
        parser.error("invalid providers or counts")
    if set(modes) & {"persistent", "launched"}:
        if not args.service:
            parser.error("service binary required")
        args.service = args.service.resolve(strict=True)
    if args.scenario not in ("restart", "identical", "divergent"):
        if modes != ["persistent"]:
            parser.error("recovery requires --providers persistent")
        if args.scenario == "partial" and not args.evict:
            parser.error("partial eviction requires --evict")
        args.metrics = True
    samples = []
    randomizer = random.Random(42)
    for _ in range(args.repetitions):
        randomizer.shuffle(modes)
        samples.extend(sample(args, mode) for mode in modes)
    result = dict(cargo=sha256(args.cargo), service=sha256(args.service) if args.service else None,
                  options=vars(args), summary=summary(samples), samples=samples)
    args.output.write_text(json.dumps(result, indent=2, default=str) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

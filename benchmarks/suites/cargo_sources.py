"""Exercise source retrieval independently of compiled artifact reuse."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

if __package__:
    from .cargo_worktrees import Provider, project, registry, sha256, write
else:
    from cargo_worktrees import Provider, project, registry, sha256, write


class SparseIndex(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        server = self.server
        server.requests.append(self.path)
        if self.path == "/config.json":
            url = f"http://127.0.0.1:{server.server_port}/archive/{{crate}}-{{version}}.crate"
            content = json.dumps(dict(dl=url)).encode()
        elif self.path == "/pr/es/pressure000":
            content = (server.root / "index/pr/es/pressure000").read_bytes()
        elif self.path == "/archive/pressure000-0.1.0.crate" and server.available:
            content = (server.root / "pressure000-0.1.0.crate").read_bytes()
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Length", str(len(content)))
        self.send_header("ETag", '"fixture"')
        self.end_headers()
        self.wfile.write(content)


def probe(cargo, service):
    with tempfile.TemporaryDirectory() as tmp, ThreadingHTTPServer(("127.0.0.1", 0), SparseIndex) as index:
        root = Path(tmp).resolve()
        index.root = root
        index.requests = []
        index.available = True
        project(root / "app", registry(root, 1, 4096))
        thread = threading.Thread(target=index.serve_forever, args=(.02,), daemon=True)
        thread.start()
        provider = Provider(root, "persistent", service, metrics=True)
        base = {k: v for k, v in os.environ.items() if not k.startswith(("CARGO_", "RUSTFLAGS", "RUSTC_WRAPPER"))}
        base.update(CARGO_STORAGE_ENDPOINT=str(provider.endpoint), CARGO_NET_RETRY="0",
                    LIB_INPUT="fresh", APP_MARKER="offline", CARGO_LOG="cargo::shared_storage::source=debug")
        rows = []

        def run(home, command):
            write(home / "config.toml",
                  '[source.crates-io]\nreplace-with="fixture"\n[source.fixture]\n'
                  f'registry="sparse+http://127.0.0.1:{index.server_port}/"\n')
            start = len(index.requests)
            offset = len(provider.calls())
            process = subprocess.run([cargo, *command], env=dict(base, CARGO_HOME=str(home)),
                                     cwd=root / "app", capture_output=True, text=True, timeout=60)
            if process.returncode:
                raise RuntimeError(process.stderr[-3000:])
            row = dict(command=command, requests=index.requests[start:], calls=provider.calls()[offset:],
                       loaded=process.stderr.count("loaded source snapshot"))
            rows.append(row)
            return row

        try:
            provider.start()
            run(root / "seed", ["generate-lockfile"])
            seed = run(root / "seed", ["fetch", "--locked", "-Zsource-cache"])
            if not any(path.startswith("/archive/") for path in seed["requests"]):
                raise RuntimeError("archive origin was never exercised")
            provider.stop()
            shutil.rmtree(root / "seed")
            index.available = False
            provider.start("--read-only")
            restored = run(root / "clean", ["fetch", "--locked", "-Zsource-cache"])
            if not restored["loaded"] or any(path.startswith("/archive/") for path in restored["requests"]):
                raise RuntimeError("fresh home did not restore the archive from storage")
            if not any(call["method"] == "Get" and call["outcome"] == "STATUS_PRESENT"
                       and call["key"].startswith("object/") for call in restored["calls"]):
                raise RuntimeError("expected a verified service read")
        finally:
            index.shutdown()
            thread.join()
            provider.stop()
        offline = run(root / "clean", ["build", "--offline", "--locked"])
        output = subprocess.check_output([root / "app/target/debug/app"], text=True)
        if offline["calls"] or output != f"0 fresh\n{root / 'app'} offline\n":
            raise RuntimeError("offline output mismatch")
        return dict(cargo=sha256(cargo), service=sha256(service), rows=rows)

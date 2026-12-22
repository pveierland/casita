"""One-shot interruption points at real Connect response boundaries."""
from contextlib import contextmanager
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler
import socket
from socketserver import ThreadingUnixStreamServer
import threading


class Connection(HTTPConnection):
    def __init__(self, endpoint):
        super().__init__("localhost", timeout=1)
        self.endpoint = endpoint

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX)
        self.sock.settimeout(1)
        self.sock.connect(str(self.endpoint))


class Forward(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def setup(self):
        super().setup()
        self.upstream = Connection(self.server.upstream)

    def finish(self):
        self.upstream.close()
        super().finish()

    def do_POST(self):
        upstream = self.upstream
        try:
            body = self.rfile.read(int(self.headers["Content-Length"]))
            if self.server.partition and self.server.committed.is_set():
                self.close_connection = True
                return
            upstream.request("POST", self.path, body, dict(self.headers))
            response = upstream.getresponse()
            data = response.read()
            if self.path.endswith("/PutIf") and response.status == 200:
                self.server.committed.set()
                self.server.release.wait(timeout=2)
                self.close_connection = True
                return
            self.send_response(response.status)
            self.send_header("Content-Type", response.getheader("Content-Type"))
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except ConnectionError:
            self.close_connection = True


@contextmanager
def interrupted(provider, scenario):
    endpoint = provider.endpoint
    provider.endpoint = provider.root / "proxy.sock"
    with ThreadingUnixStreamServer(str(provider.endpoint), Forward) as proxy:
        proxy.daemon_threads = True
        proxy.upstream = endpoint
        proxy.committed = threading.Event()
        proxy.release = threading.Event()
        proxy.partition = scenario == "replacement"
        if scenario != "cancel":
            proxy.release.set()
        worker = threading.Thread(target=proxy.serve_forever, args=(.02,))
        worker.start()
        try:
            yield proxy.committed
            if not proxy.committed.is_set():
                raise RuntimeError("writer never reached index publication")
        finally:
            proxy.release.set()
            proxy.shutdown()
            worker.join()
            provider.endpoint.unlink()
            provider.endpoint = endpoint

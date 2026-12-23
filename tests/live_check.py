"""Check the SDK against a real Heaven website on loopback, through a relay
that loses answers, closes idle connections and stands in for an outage.

    HEAVEN_TEST_ORIGIN=http://127.0.0.1:PORT HEAVEN_API_KEY=... python3 live_check.py

It makes one sandbox and deletes it. Each change is checked to happen once:
the website joins repeats by their idempotency key, and the test controller
behind it fails on a second create. Run it with the installed package, or
with PYTHONPATH=src for this checkout."""
import base64
import http.client
import os
import socket
import sys
import threading
import time
import urllib.parse
import uuid
import warnings
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Dict, List, Optional, Tuple

from heaven import Heaven, HeavenError


class Relay:
    """Sends each request on to ``origin``, also as an HTTP proxy. ``rule``
    decides first, from the method and path: ``None`` passes it, ``"lose"``
    passes it and closes the connection instead of answering, ``"close"``
    answers and then closes the connection without saying so, and a
    ``(status, body)`` answers in the origin's place. ``seen`` has the
    method, path, idempotency key, connection and proxy sign-in of each."""

    def __init__(self, origin: str) -> None:
        self.rule: Callable[[str, str], Any] = lambda method, path: None
        self.seen: List[Tuple[str, str, Optional[str], int, Optional[str]]] = []
        self.connections = self.requests = 0
        relay = self
        target = urllib.parse.urlsplit(origin)
        lock = threading.Lock()

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def setup(self) -> None:
                # Headers and body go in two writes, which must not wait for
                # the client's delayed ACK in between.
                self.request.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                super().setup()
                with lock:
                    relay.connections += 1
                    self.number = relay.connections

            def log_message(self, *args: Any) -> None:
                pass

            def serve(self) -> None:
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                # A proxy is sent the whole address.
                url = urllib.parse.urlsplit(self.path)
                path, sent = url.path, url.path + ("?" + url.query if url.query else "")
                with lock:
                    relay.requests += 1
                relay.seen.append((self.command, path, self.headers.get("Idempotency-Key"), self.number,
                                   self.headers.get("Proxy-Authorization")))
                action = relay.rule(self.command, path)
                if isinstance(action, tuple):
                    status, data = action
                    headers: List[Tuple[str, str]] = [("Content-Type", "application/json")]
                else:
                    upstream = http.client.HTTPConnection(target.hostname, target.port, timeout=60)
                    upstream.request(self.command, sent, body=body or None, headers={
                        k: v for k, v in self.headers.items() if k.lower() not in ("connection", "proxy-authorization")})
                    answer = upstream.getresponse()
                    status, data, headers = answer.status, answer.read(), answer.getheaders()
                    upstream.close()
                    if action == "lose":
                        self.close_connection = True
                        return
                self.send_response(status)
                for name, value in headers:
                    if name.lower() not in ("connection", "content-length", "transfer-encoding", "keep-alive", "date", "server"):
                        self.send_header(name, value)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                if action == "close":
                    self.close_connection = True

            do_GET = do_POST = do_PATCH = do_DELETE = serve

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = "http://127.0.0.1:%d" % self._server.server_address[1]
        threading.Thread(target=self._server.serve_forever, daemon=True).start()

    def count(self, method: str, path: str) -> List[Optional[str]]:
        return [key for m, p, key, _, _ in self.seen if (m, p) == (method, path)]


def check(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def outage(seconds: float, reply: Tuple[int, bytes]) -> Callable[[str, str], Any]:
    """Status reads fail for ``seconds`` from now."""
    return outage_of("/v2/runs/", seconds, reply)


def outage_of(part: str, seconds: float, reply: Tuple[int, bytes]) -> Callable[[str, str], Any]:
    """Requests whose path has ``part`` fail for ``seconds`` from now."""
    end = time.monotonic() + seconds
    return lambda method, path: reply if part in path and time.monotonic() < end else None


def proxies(**variables: str) -> None:
    """Proxy variables as a client made next reads them. Only these count,
    and NO_PROXY=* without others also keeps macOS's settings out."""
    for name in [name for name in os.environ if name.lower().endswith("_proxy")]:
        del os.environ[name]
    os.environ.update(variables)


def main(origin: str, key: str) -> None:
    relay = Relay(origin)
    proxies(no_proxy="*")
    client = Heaven(api_key=key, base_url=relay.url)
    api = client.sandboxes
    project = api.project()["project"]["id"]

    # The answer to the create is lost after the website made the sandbox,
    # and its status reads fail for eight seconds.
    lost: List[str] = []

    def create_rule(method: str, path: str) -> Any:
        if (method, path) == ("POST", "/v2/sandboxes") and not lost:
            lost.append(path)
            relay.rule = outage(8, (530, b"<html>error code: 1033</html>"))
            return "lose"
        return None

    relay.rule = create_rule
    began = time.monotonic()
    box = api.create(idempotency_key="smoke-" + uuid.uuid4().hex, stop_after_seconds=120, labels={"test": "live"})
    try:
        check(box.state == "running" and time.monotonic() - began >= 8, "the create did not outlast the outage")
        creates = relay.count("POST", "/v2/sandboxes")
        check(len(creates) == 2 and len(set(creates)) == 1, f"the create was not sent again with its key: {creates}")
        check(not relay.count("DELETE", f"/v2/sandboxes/{box.id}"), "the SDK deleted the sandbox it was waiting for")
        check([b.id for b in api.list(labels={"test": "live"})] == [box.id], "there is not exactly one sandbox")

        # Calls share one connection.
        relay.rule = lambda method, path: None
        before = relay.connections
        for _ in range(20):
            check(api.get(box.id).id == box.id, "a read answered another sandbox")
        check(relay.connections - before <= 1, f"20 reads took {relay.connections - before} connections")

        # A connection that was closed while it was idle is replaced at once,
        # and the change on it is made once. That is no retry, so a client
        # without retries does it too.
        relay.rule = lambda method, path: "close"
        path = "/var/tmp/live-check"
        once = Heaven(api_key=key, base_url=relay.url, max_retries=0).sandboxes.get(box.id)
        for i in range(3):
            check(once.write_file(path, f"try {i}") == 5, "short write")
        writes = relay.count("POST", f"/v2/sandboxes/{box.id}/files")
        check(len(writes) == 3 and len(set(writes)) == 3, f"a write on a closed connection was sent twice: {writes}")
        relay.rule = lambda method, path: None
        check(box.read_file(path) == b"try 2", "the last write is missing")

        # The answer to a command is lost after it started: the same job.
        lose_exec: List[str] = []

        def exec_rule(method: str, path: str) -> Any:
            if path.endswith("/exec") and not lose_exec:
                lose_exec.append(path)
                return "lose"
            return None

        relay.rule = exec_rule
        job = box.exec("printf smoke", wait=False)
        execs = relay.count("POST", f"/v2/sandboxes/{box.id}/exec")
        check(execs == [job.id, job.id], f"the command was not sent again as the same job: {execs} {job.id}")
        check(box.result(job.id).wait().stdout == "smoke", "the command's output is missing")

        # Threads share the connections and get their own answers.
        relay.rule = lambda method, path: None
        before = relay.connections
        wrong: List[Any] = []

        def caller(n: int) -> None:
            for _ in range(10):
                got: Any = api.get(box.id).id if n % 3 == 0 else api.project()["project"]["id"] if n % 3 == 1 else box.result(job.id).id
                if got != (box.id, project, job.id)[n % 3]:
                    wrong.append(got)

        threads = [threading.Thread(target=caller, args=(n,)) for n in range(16)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        check(not wrong, f"a thread got another's answer: {wrong[:3]}")
        check(relay.connections - before <= 16, f"16 threads took {relay.connections - before} connections")

        # A forked child opens its own connections and gets its own answers.
        if hasattr(os, "fork"):
            read, write = os.pipe()
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", DeprecationWarning)  # this process has threads
                pid = os.fork()
            if pid == 0:
                ok = False
                try:
                    ok = all(api.project()["project"]["id"] == project for _ in range(10))
                finally:
                    os.write(write, b"1" if ok else b"0")
                    os._exit(0)
            os.close(write)
            parent = all(api.get(box.id).id == box.id for _ in range(10))
            child = os.read(read, 1)
            os.waitpid(pid, 0)
            check(parent and child == b"1", "a forked process got another's answer")

        # The answer to a stop is lost: it is sent again with its key and ends
        # stopped. The test controller ends a stop and a start at once, so
        # only the create above waits for status reads.
        lose_stop: List[str] = []

        def stop_rule(method: str, path: str) -> Any:
            if path.endswith("/stop") and not lose_stop:
                lose_stop.append(path)
                return "lose"
            return None

        relay.rule = stop_rule
        check(box.stop().state == "stopped", "the stop did not end stopped")
        stops = relay.count("POST", f"/v2/sandboxes/{box.id}/stop")
        check(len(stops) == 2 and len(set(stops)) == 1, f"the stop was not sent again with its key: {stops}")
        relay.rule = lambda method, path: None
        check(box.start(stop_after_seconds=120).state == "running", "the start did not run")
        check(box.read_file(path) == b"try 2", "the file did not survive the stop")

        # Through a proxy from the environment, with its sign-in, the answer
        # to a change is lost and the change is sent again once. Then the
        # proxy fails for three seconds while the output is read, which goes
        # on where it was. NO_PROXY keeps the proxy out.
        proxies(http_proxy=f"http://live:p%40ss@{relay.url[len('http://'):]}")
        proxied = Heaven(api_key=key, base_url=origin).sandboxes.get(box.id)
        proxies(no_proxy="*")
        relay.seen.clear()
        relay.rule = exec_rule
        lose_exec.clear()
        via = proxied.exec("printf smoke", wait=False)
        relay.rule = outage_of("/jobs/", 3, (502, b"<html>Bad Gateway</html>"))
        began = time.monotonic()
        check("".join(chunk.stdout for chunk in via.stream()) == "smoke", "the command through the proxy has no output")
        check(time.monotonic() - began >= 3, "the read did not outlast the proxy's outage")
        sign_in = "Basic " + base64.b64encode(b"live:p@ss").decode()
        check(relay.count("POST", f"/v2/sandboxes/{box.id}/exec") == [via.id, via.id], "the change was not sent again")
        check({entry[4] for entry in relay.seen} == {sign_in}, "a request reached the proxy without its sign-in")
        proxies(http_proxy=relay.url, no_proxy="127.0.0.1")
        bypass = Heaven(api_key=key, base_url=origin)
        proxies(no_proxy="*")
        before = len(relay.seen)
        check(bypass.sandboxes.get(box.id).id == box.id and len(relay.seen) == before, "NO_PROXY did not keep the proxy out")
    finally:
        relay.rule = lambda method, path: None
        check(box.delete().state == "deleted", "the sandbox was not deleted")
        client.close()
    print(f"Live check passed with {relay.connections} connections for {relay.requests} requests; the sandbox was deleted.")


if __name__ == "__main__":
    try:
        main(os.environ["HEAVEN_TEST_ORIGIN"], os.environ["HEAVEN_API_KEY"])
    except (HeavenError, RuntimeError) as error:
        sys.exit(f"live check failed: {error}")

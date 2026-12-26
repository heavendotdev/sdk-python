"""A stand-in for Heaven on a loopback port, and a clock that takes no time."""
from __future__ import annotations

import gzip
import json
import os
import pathlib
import socket
import ssl
import sys
import threading
import unittest
import urllib.parse
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Dict, List, Optional
from unittest import mock

# HEAVEN_SDK_INSTALLED=1 tests the installed package instead of this checkout.
if os.environ.get("HEAVEN_SDK_INSTALLED") != "1":
    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "src"))

#: Close the connection without an answer.
DROP = object()


@dataclass
class Seen:
    method: str
    path: str
    query: Dict[str, str]
    headers: Dict[str, str]
    body: bytes
    at: float
    #: Which connection it came on, counted from 0.
    conn: int = 0
    #: The protocol that TLS agreed on, if it was TLS.
    alpn: Optional[str] = None

    @property
    def json(self) -> Any:
        return json.loads(self.body) if self.body else None

    @property
    def key(self) -> Optional[str]:
        return self.headers.get("idempotency-key")

    @property
    def line(self) -> str:
        return f"{self.method} {self.path}" + ("?" + urllib.parse.urlencode(self.query) if self.query else "")


@dataclass
class FakeHeaven:
    """Records each request and answers with ``answer``, or in order from
    ``script``. A reply is ``(status, body)``."""

    script: List[Any] = field(default_factory=list)
    answer: Optional[Callable[[Seen], Any]] = None
    gzip_answers: bool = False
    clock: Any = None
    #: A server context to answer over TLS.
    tls: Optional[ssl.SSLContext] = None
    #: Close each connection after its answer without saying so, as a server
    #: does with one that stayed idle too long.
    close_idle: bool = False
    seen: List[Seen] = field(default_factory=list)
    #: The address of each connection, in the order they came.
    peers: List[Any] = field(default_factory=list)

    def __enter__(self) -> "FakeHeaven":
        fake = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def setup(self) -> None:
                # Headers and body go in two writes. Without this, a kept
                # connection waits for the client's delayed ACK in between,
                # 40 ms on Linux. Go's server sets it too.
                self.request.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                if isinstance(self.request, ssl.SSLSocket):
                    self.request.do_handshake()
                super().setup()
                fake.peers.append(self.client_address)
                self.conn = len(fake.peers) - 1

            def log_message(self, *args: Any) -> None:
                pass

            def _serve(self) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length)
                if len(body) < length:  # the client went away, so this is no request
                    self.close_connection = True
                    return
                url = urllib.parse.urlsplit(self.path)
                alpn = self.request.selected_alpn_protocol() if isinstance(self.request, ssl.SSLSocket) else None
                seen = Seen(self.command, url.path, dict(urllib.parse.parse_qsl(url.query)),
                            {k.lower(): v for k, v in self.headers.items()}, body, fake.clock.now if fake.clock else 0,
                            self.conn, alpn)
                fake.seen.append(seen)
                reply = fake.answer(seen) if fake.answer else fake.script.pop(0) if fake.script else refusal(500, "not_scripted")
                if reply is DROP or fake.close_idle:
                    self.close_connection = True
                if reply is DROP:
                    return
                status, payload = reply
                raw = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
                self.send_response(status)
                if fake.gzip_answers:
                    raw = gzip.compress(raw)
                    self.send_header("Content-Encoding", "gzip")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            do_GET = do_POST = do_PATCH = do_DELETE = _serve

        class Server(ThreadingHTTPServer):
            request_queue_size = 128  # a hundred connections can come at once

        self._server = Server(("127.0.0.1", 0), Handler)
        if self.tls:
            self._server.socket = self.tls.wrap_socket(self._server.socket, server_side=True, do_handshake_on_connect=False)
        self._server.handle_error = quiet(self._server)  # type: ignore[method-assign]
        threading.Thread(target=self._server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True).start()
        return self

    def __exit__(self, *exc: Any) -> None:
        self._server.shutdown()
        self._server.server_close()

    @property
    def lines(self) -> List[str]:
        return [r.line for r in self.seen]

    @property
    def port(self) -> int:
        return self._server.server_address[1]

    def client(self, **options: Any) -> Any:
        from heaven import Heaven

        return Heaven("project-key", base_url="http://127.0.0.1:%d" % self.port, **options)


def quiet(server: ThreadingHTTPServer) -> Callable[[Any, Any], None]:
    """Report errors of the server's own, not a client that went away."""
    def handle_error(request: Any, address: Any) -> None:
        if not isinstance(sys.exc_info()[1], (BrokenPipeError, ConnectionResetError, ssl.SSLError)):
            ThreadingHTTPServer.handle_error(server, request, address)
    return handle_error


class Clock:
    """Time that only passes when the SDK waits."""

    def __init__(self) -> None:
        self.now = 1000.0

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds

    async def sleep_async(self, seconds: float) -> None:
        self.now += seconds


class HeavenTest(unittest.TestCase):
    def setUp(self) -> None:
        import heaven._core
        import heaven.client

        self.clock = Clock()
        for target, name, value in ((heaven.client, "time", self.clock), (heaven._core, "time", self.clock),
                                    (heaven.client.asyncio, "sleep", self.clock.sleep_async)):
            patch = mock.patch.object(target, name, value)
            patch.start()
            self.addCleanup(patch.stop)

    def serve(self, *script: Any, answer: Optional[Callable[[Seen], Any]] = None, **options: Any) -> FakeHeaven:
        server = FakeHeaven(list(script), answer, clock=self.clock, **options).__enter__()
        self.addCleanup(server.__exit__)
        return server


def refusal(status: int, code: str, **more: Any) -> tuple:
    return status, {"error": {"code": code, "message": f"Refused with {code}.", **more}}


def sandbox(state: str, **more: Any) -> tuple:
    return 200, {"sandbox": "s", "name": "web", "state": state, "reason": None, "run": "r", "size": "medium",
                 "nested": False, "labels": {}, "created_at": "2026-12-21T17:20:04Z", "cost": None, **more}


def job(state: str, **more: Any) -> tuple:
    return 200, {"sandbox": "s", "job": "j", "state": state, "reason": None, "exit_code": 0 if state == "finished" else None,
                 "stdout": "", "stderr": "", "encoding": "utf-8", "truncated": False, "stdout_bytes": 0, "stderr_bytes": 0,
                 "next": "0.0", **more}

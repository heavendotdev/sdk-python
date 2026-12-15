"""A stand-in for Heaven's lobby on a loopback port.

It records each request and answers from a script (one reply per request,
in order) or, once the script is used up, from ``default``. A reply is
``(status, body)`` or ``(status, body, headers)``, where ``body`` is a JSON
value, bytes, or :data:`DROP` to close the connection without an answer, as
a lost answer looks to the client.
"""
from __future__ import annotations

import gzip
import json
import threading
import urllib.parse
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Dict, List, Optional

DROP = object()


@dataclass
class Seen:
    method: str
    path: str
    query: Dict[str, List[str]]
    headers: Dict[str, str]
    body: bytes = b""

    @property
    def json(self) -> Any:
        return json.loads(self.body) if self.body else None


@dataclass
class FakeHeaven:
    script: List[Any] = field(default_factory=list)
    default: Optional[Callable[[Seen], Any]] = None
    gzip_answers: bool = False
    seen: List[Seen] = field(default_factory=list)

    def __enter__(self) -> "FakeHeaven":
        fake = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args: Any) -> None:
                pass

            def _serve(self) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length) if length else b""
                url = urllib.parse.urlsplit(self.path)
                seen = Seen(
                    self.command,
                    url.path,
                    urllib.parse.parse_qs(url.query, keep_blank_values=True),
                    {k.lower(): v for k, v in self.headers.items()},
                    body,
                )
                fake.seen.append(seen)
                reply = fake.script.pop(0) if fake.script else fake.default(seen) if fake.default else (500, b"no reply scripted")
                status, payload = reply[0], reply[1]
                headers = dict(reply[2]) if len(reply) > 2 else {}
                if payload is DROP:
                    self.close_connection = True
                    return
                raw = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
                if fake.gzip_answers:
                    raw = gzip.compress(raw)
                    headers["Content-Encoding"] = "gzip"
                self.send_response(status)
                headers.setdefault("Content-Type", "application/json")
                headers.setdefault("Heaven-Request-Id", "req-from-fake")
                for k, v in headers.items():
                    self.send_header(k, str(v))
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            do_GET = _serve
            do_POST = _serve
            do_DELETE = _serve

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *exc: Any) -> None:
        self._server.shutdown()
        self._server.server_close()

    @property
    def url(self) -> str:
        host, port = self._server.server_address[:2]
        return f"http://{host}:{port}"


def ok(data: Any, **headers: Any) -> tuple:
    return (200, {"version": 1, "data": data}, headers)


def refusal(status: int, **error: Any) -> tuple:
    headers = {}
    if "retry_after" in error:
        headers["Retry-After"] = error["retry_after"]
    return (status, {"version": 1, "error": error}, headers)

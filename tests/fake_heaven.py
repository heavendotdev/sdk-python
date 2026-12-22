"""A stand-in for Heaven on a loopback port, and a clock that takes no time."""
from __future__ import annotations

import gzip
import json
import pathlib
import sys
import threading
import unittest
import urllib.parse
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Dict, List, Optional
from unittest import mock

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
    seen: List[Seen] = field(default_factory=list)

    def __enter__(self) -> "FakeHeaven":
        fake = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args: Any) -> None:
                pass

            def _serve(self) -> None:
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                url = urllib.parse.urlsplit(self.path)
                seen = Seen(self.command, url.path, dict(urllib.parse.parse_qsl(url.query)),
                            {k.lower(): v for k, v in self.headers.items()}, body, fake.clock.now if fake.clock else 0)
                fake.seen.append(seen)
                reply = fake.answer(seen) if fake.answer else fake.script.pop(0) if fake.script else refusal(500, "not_scripted")
                if reply is DROP:
                    self.close_connection = True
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

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self._server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True).start()
        return self

    def __exit__(self, *exc: Any) -> None:
        self._server.shutdown()
        self._server.server_close()

    @property
    def lines(self) -> List[str]:
        return [r.line for r in self.seen]

    def client(self, **options: Any) -> Any:
        from heaven import Heaven

        return Heaven("project-key", base_url="http://127.0.0.1:%d" % self._server.server_address[1], **options)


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
        import heaven.client
        import heaven.sandboxes

        self.clock = Clock()
        for target, name, value in ((heaven.client, "time", self.clock), (heaven.sandboxes, "time", self.clock),
                                    (heaven.sandboxes.asyncio, "sleep", self.clock.sleep_async)):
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
                 "nested": False, "labels": {}, "protected": False, "created_at": "2026-12-21T17:20:04Z", "cost": None, **more}


def job(state: str, **more: Any) -> tuple:
    return 200, {"sandbox": "s", "job": "j", "state": state, "reason": None, "exit_code": 0 if state == "finished" else None,
                 "stdout": "", "stderr": "", "encoding": "utf-8", "truncated": False, "stdout_bytes": 0, "stderr_bytes": 0,
                 "next": "0.0", **more}

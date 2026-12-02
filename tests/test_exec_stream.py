"""exec_stream against a loopback lobby that writes its answer a line at a
time, chunked, as the lobby does."""
from __future__ import annotations

import base64
import http.server
import io
import json
import pathlib
import sys
import threading
import time
import unittest
from typing import Any, Callable, Dict, List

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "src"))

from heaven import (  # noqa: E402
    BusyError,
    ConflictError,
    ExecStreamError,
    Heaven,
    HeavenError,
    OutputChunk,
    UnknownOutcomeError,
)


class Stream:
    """The handler's side of one streamed answer."""

    def __init__(self, handler: http.server.BaseHTTPRequestHandler) -> None:
        self.h = handler
        handler.send_response(200)
        handler.send_header("Content-Type", "application/x-ndjson")
        handler.send_header("Heaven-Request-Id", "req-stream")
        handler.send_header("Transfer-Encoding", "chunked")
        handler.end_headers()
        handler.wfile.flush()

    def line(self, v: Any) -> "Stream":
        data = (json.dumps(v) + "\n").encode()
        self.h.wfile.write(b"%x\r\n%s\r\n" % (len(data), data))
        self.h.wfile.flush()
        return self

    def out(self, stream: str, data: bytes) -> "Stream":
        return self.line({stream: base64.b64encode(data).decode()})

    def end(self) -> None:
        self.h.wfile.write(b"0\r\n\r\n")
        self.h.wfile.flush()


class Lobby:
    """A loopback server whose every request runs ``serve``."""

    def __init__(self, serve: Callable[[http.server.BaseHTTPRequestHandler], None]) -> None:
        self.requests: List[Dict[str, Any]] = []
        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self) -> None:
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                outer.requests.append({"path": self.path, "headers": dict(self.headers), "body": body})
                try:
                    serve(self)
                except (BrokenPipeError, ConnectionResetError):
                    pass
                self.close_connection = True

            def log_message(self, *args: Any) -> None:
                pass

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


def refuse(status: int, body: str) -> Callable[[http.server.BaseHTTPRequestHandler], None]:
    def serve(h: http.server.BaseHTTPRequestHandler) -> None:
        raw = body.encode()
        h.send_response(status)
        h.send_header("Content-Type", "application/json" if body.startswith("{") else "text/html")
        h.send_header("Content-Length", str(len(raw)))
        h.end_headers()
        h.wfile.write(raw)

    return serve


class Case(unittest.TestCase):
    def lobby(self, serve: Callable[[http.server.BaseHTTPRequestHandler], None], **kw: Any) -> Heaven:
        self.fake = Lobby(serve)
        self.addCleanup(self.fake.close)
        return Heaven("heaven1-test-key", base_url=self.fake.url, **kw)


class TestExecStream(Case):
    def test_output_arrives_before_the_command_ends(self) -> None:
        read, ended = threading.Event(), threading.Event()

        def serve(h: Any) -> None:
            s = Stream(h).out("stdout", b"building\n")
            # The command goes on until the client has its first output.
            if not read.wait(10):
                raise AssertionError("the client never read the first output")
            s.out("stdout", b"done\n").line({"exit_code": 0}).end()
            ended.set()

        client = self.lobby(serve)
        with client.exec_stream("blog", "make") as run:
            chunks = iter(run)
            self.assertEqual(next(chunks), OutputChunk("stdout", b"building\n"))
            self.assertFalse(ended.is_set(), "the first output came only after the command ended")
            read.set()
            self.assertEqual([c.text for c in chunks], ["done\n"])
            self.assertEqual(run.exit_code, 0)
            self.assertEqual(run.heaven_request_id, "req-stream")
        sent = self.fake.requests[0]
        self.assertEqual(sent["path"], "/v1/computer/exec")
        self.assertEqual(sent["headers"]["Accept"], "application/x-ndjson")
        self.assertNotIn("Idempotency-Key", sent["headers"])
        self.assertEqual(json.loads(sent["body"]), {"computer": "blog", "command": "make"})

    def test_channels_arrive_apart_as_bytes_and_a_nonzero_exit_is_the_answer(self) -> None:
        binary = bytes([0, 1, 0xFF, 0xE2, 10])

        def serve(h: Any) -> None:
            (Stream(h).out("stdout", binary).out("stderr", b"warning: x\n").out("stdout", b"more")
             .line({"later": True})  # a line this SDK does not know is skipped
             .line({"exit_code": 3}).end())

        client = self.lobby(serve)
        stdout, stderr = io.BytesIO(), io.BytesIO()
        with client.exec_stream("blog", "make") as run:
            self.assertEqual(run.copy_to(stdout, stderr), 3)
            self.assertEqual(run.exit_code, 3)
        self.assertEqual(stdout.getvalue(), binary + b"more")
        self.assertEqual(stderr.getvalue(), b"warning: x\n")

    def test_a_cut_stream_is_unknown_and_never_sent_again(self) -> None:
        def serve(h: Any) -> None:
            Stream(h).out("stdout", b"half")
            h.connection.close()  # the connection closes mid-answer, no final chunk

        client = self.lobby(serve)
        got: List[bytes] = []
        with client.exec_stream("blog", "deploy") as run:
            with self.assertRaises(ExecStreamError) as caught:
                for c in run:
                    got.append(c.data)
            with self.assertRaises(ExecStreamError):
                run.exit_code
        self.assertEqual(got, [b"half"])
        self.assertIsInstance(caught.exception, UnknownOutcomeError)
        self.assertFalse(caught.exception.from_heaven)
        self.assertEqual(len(self.fake.requests), 1, "a command is never run again")

    def test_a_stream_without_its_exit_status_is_unknown(self) -> None:
        for lines in ([{"stdout": base64.b64encode(b"x").decode()}], [{"stdout": "not base64!"}, {"exit_code": 0}]):
            def serve(h: Any, lines: List[Dict[str, Any]] = lines) -> None:
                s = Stream(h)
                for line in lines:
                    s.line(line)
                s.end()

            client = self.lobby(serve)
            with client.exec_stream("blog", "deploy") as run:
                with self.assertRaises(ExecStreamError) as caught:
                    run.copy_to(io.BytesIO(), io.BytesIO())
                self.assertFalse(caught.exception.from_heaven)

    def test_the_lobbys_error_line_ends_the_stream_with_its_message(self) -> None:
        message = "The connection closed before the command finished, so whether it ran is unknown. Check the Computer before running it again."
        client = self.lobby(lambda h: Stream(h).out("stderr", b"partial\n").line({"error": message}).end())
        with client.exec_stream("blog", "deploy") as run:
            chunks = iter(run)
            self.assertEqual(next(chunks).stream, "stderr")
            with self.assertRaises(ExecStreamError) as caught:
                next(chunks)
        e = caught.exception
        self.assertTrue(e.from_heaven)
        self.assertEqual((e.kind, e.message, e.heaven_request_id), ("unknown", message, "req-stream"))
        self.assertEqual(len(self.fake.requests), 1)

    def test_a_refusal_before_the_stream_is_the_ordinary_error_sent_once(self) -> None:
        paused = '{"version":1,"error":{"kind":"conflict","message":"blog is paused. Run `resume blog` first.","action":{"command":"resume","line":"resume blog"}}}'
        busy = '{"version":1,"error":{"kind":"busy","message":"The host is busy, so the command did not run."}}'
        for status, body, cls in ((409, paused, ConflictError), (429, busy, BusyError), (502, "<html>bad gateway</html>", UnknownOutcomeError)):
            client = self.lobby(refuse(status, body))
            with self.assertRaises(HeavenError) as caught:
                client.exec_stream("blog", "make")
            self.assertIs(type(caught.exception), cls)
            self.assertEqual(caught.exception.status, status)
            self.assertEqual(len(self.fake.requests), 1, f"{status} was sent again")
        self.assertEqual(caught.exception.kind, "unknown")  # a proxy's 502: the command may have started

    def test_leaving_early_ends_the_request(self) -> None:
        for how in ("with", "break"):
            gone = threading.Event()

            def serve(h: Any) -> None:
                s = Stream(h)
                try:
                    for i in range(300):
                        s.out("stdout", f"line {i}\n".encode())
                        time.sleep(0.02)
                except (BrokenPipeError, ConnectionResetError):
                    gone.set()  # the client left: the lobby stops the command

            client = self.lobby(serve)
            if how == "with":
                with client.exec_stream("blog", "tail -f log") as run:
                    self.assertEqual(next(iter(run)).text, "line 0\n")
            else:
                run = client.exec_stream("blog", "tail -f log")
                for c in run:
                    break  # the iterator is dropped and closed
            self.assertTrue(gone.wait(10), f"{how}: the request did not end")
            with self.assertRaises(ExecStreamError):
                run.exit_code

    def test_the_stream_has_its_own_timeout(self) -> None:
        def slow(h: Any) -> None:
            s = Stream(h).out("stdout", b"a")
            time.sleep(0.8)
            s.line({"exit_code": 0}).end()

        # The client's short timeout for other requests does not cut it.
        client = self.lobby(slow, timeout=0.2)
        with client.exec_stream("blog", "sleep 1") as run:
            self.assertEqual(run.copy_to(io.BytesIO(), io.BytesIO()), 0)

        release = threading.Event()
        quiet = self.lobby(lambda h: (Stream(h), release.wait(20)))
        self.addCleanup(release.set)
        start = time.monotonic()
        with quiet.exec_stream("blog", "sleep 600", timeout=0.5) as run:
            with self.assertRaises(ExecStreamError) as caught:
                list(run)
        self.assertIn("timeout", caught.exception.message)
        self.assertLess(time.monotonic() - start, 5)

    def test_large_input_goes_as_the_request_body(self) -> None:
        client = self.lobby(lambda h: Stream(h).line({"exit_code": 0}).end())
        data = bytes(1 << 20) + b"x"
        with client.exec_stream("blog", "tar xf -", stdin=data) as run:
            self.assertEqual(run.copy_to(io.BytesIO(), io.BytesIO()), 0)
        sent = self.fake.requests[0]
        self.assertEqual(sent["path"], "/v1/computer/exec?computer=blog&command=tar+xf+-")
        self.assertEqual(sent["headers"]["Content-Type"], "application/octet-stream")
        self.assertEqual(sent["body"], data)


if __name__ == "__main__":
    unittest.main()

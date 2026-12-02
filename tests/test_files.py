"""Uploads and downloads against a loopback stand-in that moves files as
the lobby's /v1/computer/exec does (internal/lobby/remote_files.go): an
upload is the chunked request body, refused before ``100 Continue`` when
the Computer or path is wrong, and answered {path, bytes} once whole; a
download is the file's bytes, chunked, and one the host cut short ends
without its last chunk, never as a whole file."""
from __future__ import annotations

import io
import json
import os
import pathlib
import stat
import sys
import tempfile
import threading
import unittest
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, Iterator, List, Optional

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "src"))

from heaven import (  # noqa: E402
    BusyError,
    DeniedError,
    DownloadCutError,
    Heaven,
    HeavenError,
    NotFoundError,
    UnavailableError,
    UnknownOutcomeError,
    UploadResult,
)

# Every byte value, 75 KiB.
BINARY = bytes(range(256)) * 300


class FileLobby:
    """The stand-in. ``script`` holds one step per request, in order:
    ``busy`` (refused before the file, nothing changed), ``proxy_502``,
    ``lose_answer`` (the whole file read, then no answer), ``cut_upload``
    (some of the file read, then the connection broken) and
    ``cut_download`` (half the file, then the connection broken)."""

    def __init__(self) -> None:
        self.files: Dict[str, bytes] = {}
        self.seen: List[Dict[str, Any]] = []
        self.script: List[str] = []
        lobby = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args: Any) -> None:
                pass

            def _json(self, status: int, body: Any) -> None:
                raw = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Heaven-Request-Id", "req-files")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def _refuse(self, status: int, kind: str, message: str) -> None:
                self._json(status, {"version": 1, "error": {"kind": kind, "message": message}})

            def _start(self) -> Optional[str]:
                """Record the request and answer what comes before its body; the step left to do."""
                url = urllib.parse.urlsplit(self.path)
                self.q = {k: v[0] for k, v in urllib.parse.parse_qs(url.query).items()}
                lobby.seen.append({"method": self.command, "query": self.q, "headers": {k.lower(): v for k, v in self.headers.items()}})
                step = lobby.script.pop(0) if lobby.script else None
                if step == "proxy_502":
                    self.close_connection = True
                    self.send_response(502)
                    self.send_header("Content-Type", "text/html")
                    self.send_header("Content-Length", "9")
                    self.end_headers()
                    self.wfile.write(b"<html/>\r\n")
                    return "answered"
                if step == "busy":
                    self.close_connection = True
                    self._refuse(429, "busy", "The Computer is busy.")
                    return "answered"
                if self.q.get("computer") == "missing":
                    self.close_connection = True
                    self._refuse(404, "not_found", f"No Computer \"{self.q['computer']}\" that you can access.")
                    return "answered"
                path = self.q.get("upload", "")
                if path.startswith("/root/"):
                    self.close_connection = True
                    self._refuse(403, "denied", f"Could not write \"{path}\": permission denied.")
                    return "answered"
                return step

            def handle_expect_100(self) -> bool:
                self.step = self._start()
                if self.step == "answered":
                    return False
                return super().handle_expect_100()

            def _chunks(self) -> Iterator[bytes]:
                while True:
                    size = int(self.rfile.readline().split(b";")[0], 16)
                    if size == 0:
                        self.rfile.readline()
                        return
                    data = self.rfile.read(size)
                    self.rfile.readline()
                    yield data

            def do_POST(self) -> None:
                if not hasattr(self, "step"):
                    self.step = self._start()  # no Expect: answered here instead
                    if self.step == "answered":
                        return
                step, path = self.step, self.q["upload"]
                del self.step
                body = b""
                try:
                    for data in self._chunks():
                        body += data
                        if step == "cut_upload":
                            self.close_connection = True
                            return  # some of the file, then the connection breaks
                except (ValueError, OSError):
                    self.close_connection = True
                    return  # the client broke off: the old file stays
                if step == "lose_answer":
                    self.close_connection = True
                    return  # the whole file, and no answer
                lobby.files[path] = body
                self._json(200, {"version": 1, "data": {"path": path, "bytes": len(body)}})

            def do_GET(self) -> None:
                step = self._start()
                if step == "answered":
                    return
                path = self.q["download"]
                data = lobby.files.get(path)
                if data is None:
                    return self._refuse(404, "not_found", f"Could not read \"{path}\": no such file or directory.")
                self.send_response(200)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Transfer-Encoding", "chunked")
                self.end_headers()
                half = len(data) // 2
                for piece in (data[:half], data[half:]):
                    if piece:
                        self.wfile.write(b"%x\r\n%b\r\n" % (len(piece), piece))
                    if step == "cut_download":
                        self.wfile.flush()
                        self.close_connection = True
                        return  # the host stopped: no last chunk
                self.wfile.write(b"0\r\n\r\n")

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)

    def __enter__(self) -> "FileLobby":
        self._thread.start()
        return self

    def __exit__(self, *exc: Any) -> None:
        self._server.shutdown()
        self._server.server_close()

    @property
    def url(self) -> str:
        host, port = self._server.server_address[:2]
        return f"http://{host}:{port}"


class Case(unittest.TestCase):
    def setUp(self) -> None:
        self.lobby = FileLobby().__enter__()
        self.addCleanup(self.lobby.__exit__)
        self.client = Heaven("heaven1-test-key", base_url=self.lobby.url, timeout=10)
        self.slept: List[float] = []
        self.client._sleep = self.slept.append
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)

    def local(self, name: str) -> str:
        return os.path.join(self.dir.name, name)

    def pipe(self, *chunks: bytes) -> Any:
        """A pipe's read end, written in a thread, read once."""
        r, w = os.pipe()

        def write() -> None:
            with os.fdopen(w, "wb") as out:
                for c in chunks:
                    try:
                        out.write(c)
                    except BrokenPipeError:
                        return

        writer = threading.Thread(target=write, daemon=True)
        writer.start()
        f = os.fdopen(r, "rb")
        self.addCleanup(f.close)
        return f


class TestFiles(Case):
    def test_binary_and_empty_files_go_up_and_come_back_whole(self) -> None:
        up = self.client.files.upload("my-site", "/srv/blob", BINARY, mode=0o640)
        self.assertEqual(up, UploadResult(path="/srv/blob", bytes=len(BINARY)))
        seen = self.lobby.seen[-1]
        self.assertEqual(seen["query"], {"computer": "my-site", "upload": "/srv/blob", "mode": "0640"})
        self.assertEqual(seen["headers"]["content-type"], "application/octet-stream")
        self.assertEqual(seen["headers"]["authorization"], "Bearer heaven1-test-key")
        self.assertNotIn("idempotency-key", seen["headers"])

        out = io.BytesIO()
        self.assertEqual(self.client.files.download("my-site", "/srv/blob", out), len(BINARY))
        self.assertEqual(out.getvalue(), BINARY)
        self.assertEqual(self.lobby.seen[-1]["query"], {"computer": "my-site", "download": "/srv/blob"})

        self.assertEqual(self.client.files.upload("my-site", "/srv/empty", b"").bytes, 0)
        out = io.BytesIO()
        self.assertEqual(self.client.files.download("my-site", "/srv/empty", out), 0)
        self.assertEqual(out.getvalue(), b"")

    def test_local_files_stream_both_ways_and_leave_no_part_file(self) -> None:
        pathlib.Path(self.local("app.tar")).write_bytes(BINARY)
        self.client.files.upload_file("my-site", self.local("app.tar"), "/srv/app.tar", mode="0600")
        self.assertEqual(self.lobby.files["/srv/app.tar"], BINARY)
        self.assertEqual(self.client.files.download_file("my-site", "/srv/app.tar", self.local("copy.tar")), len(BINARY))
        self.assertEqual(pathlib.Path(self.local("copy.tar")).read_bytes(), BINARY)
        self.assertEqual(sorted(os.listdir(self.dir.name)), ["app.tar", "copy.tar"])

    def test_a_pipe_and_a_generator_stream_up(self) -> None:
        self.client.files.upload("my-site", "/srv/piped", self.pipe(BINARY, BINARY, BINARY))
        self.assertEqual(self.lobby.files["/srv/piped"], BINARY * 3)
        self.client.files.upload("my-site", "/srv/generated", (BINARY[i : i + 1000] for i in range(0, len(BINARY), 1000)))
        self.assertEqual(self.lobby.files["/srv/generated"], BINARY)
        self.client.files.upload("my-site", "/srv/gaps", iter([b"a", b"", b"b"]))  # an empty piece is not the end
        self.assertEqual(self.lobby.files["/srv/gaps"], b"ab")

    def test_a_refusal_comes_before_the_file_is_read(self) -> None:
        pipe = self.pipe(b"first bytes")
        with self.assertRaises(NotFoundError) as caught:
            self.client.files.upload("missing", "/srv/x", pipe)
        self.assertEqual((caught.exception.status, caught.exception.heaven_request_id), (404, "req-files"))
        self.assertEqual(os.read(pipe.fileno(), 100), b"first bytes")  # never read
        with self.assertRaises(NotFoundError):
            self.client.files.upload("missing", "/srv/x", os.urandom(8 << 20))
        with self.assertRaises(DeniedError):
            self.client.files.upload("my-site", "/root/x", b"data")
        with self.assertRaises(NotFoundError):
            self.client.files.download("my-site", "/srv/none", io.BytesIO())
        self.assertEqual(len(self.lobby.seen), 4)

    def test_busy_before_the_file_is_sent_again_even_from_a_pipe(self) -> None:
        self.lobby.script = ["busy"]
        self.client.files.upload("my-site", "/srv/after-busy", self.pipe(BINARY))
        self.assertEqual(self.lobby.files["/srv/after-busy"], BINARY)
        self.assertEqual(len(self.lobby.seen), 2)
        self.assertEqual(self.slept, [0.5])

    def test_an_upload_whose_answer_is_lost_is_sent_again_from_what_can_be_read_again(self) -> None:
        self.lobby.script = ["lose_answer"]
        self.assertEqual(self.client.files.upload("my-site", "/srv/again", BINARY).bytes, len(BINARY))
        self.lobby.script = ["lose_answer"]
        pathlib.Path(self.local("f")).write_bytes(BINARY)
        with open(self.local("f"), "rb") as f:
            f.seek(1000)  # sent from where it stands, again from there
            self.assertEqual(self.client.files.upload("my-site", "/srv/again", f).bytes, len(BINARY) - 1000)
        self.assertEqual(self.lobby.files["/srv/again"], BINARY[1000:])
        self.assertEqual(len(self.lobby.seen), 4)

    def test_a_pipe_whose_answer_is_lost_is_unknown_and_never_sent_again(self) -> None:
        self.lobby.script = ["lose_answer"]
        with self.assertRaises(UnknownOutcomeError) as caught:
            self.client.files.upload("my-site", "/srv/once", self.pipe(BINARY))
        self.assertIn("sent whole", caught.exception.message)
        self.assertEqual(len(self.lobby.seen), 1)

    def test_a_pipe_cut_short_leaves_the_file_unchanged_and_is_never_sent_again(self) -> None:
        self.lobby.files["/srv/old"] = b"old"
        self.lobby.script = ["cut_upload"]
        # Far more than a machine buffers between the client and the server
        # (a loopback connection takes a few MiB, more on a busy machine), so
        # the cut always comes before the end. Made as it is read: 75 MiB.
        with self.assertRaises(UnavailableError) as caught:
            self.client.files.upload("my-site", "/srv/old", self.pipe(*[BINARY] * 1024))
        self.assertNotIsInstance(caught.exception, UnknownOutcomeError)
        self.assertRegex(caught.exception.message, r"cut short after \d+ bytes, so the file is unchanged")
        self.assertEqual(self.lobby.files["/srv/old"], b"old")
        self.assertEqual(len(self.lobby.seen), 1)

    def test_a_source_that_fails_is_its_own_error(self) -> None:
        def broken() -> Iterator[bytes]:
            yield b"some"
            raise OSError("disk read failed")

        with self.assertRaisesRegex(OSError, "disk read failed"):
            self.client.files.upload("my-site", "/srv/x", broken())
        with self.assertRaisesRegex(TypeError, "not bytes"):
            self.client.files.upload("my-site", "/srv/x", io.StringIO("text"))
        self.assertNotIn("/srv/x", self.lobby.files)

    def test_a_download_cut_short_raises_after_the_bytes_that_arrived(self) -> None:
        self.lobby.files["/srv/big"] = BINARY
        self.lobby.script = ["cut_download"]
        out = io.BytesIO()
        with self.assertRaises(DownloadCutError) as caught:
            self.client.files.download("my-site", "/srv/big", out)
        self.assertEqual(caught.exception.kind, "unavailable")
        self.assertEqual(caught.exception.bytes, len(BINARY) // 2)
        self.assertEqual(out.getvalue(), BINARY[: len(BINARY) // 2])
        self.assertEqual(len(self.lobby.seen), 1)

    def test_a_file_download_cut_short_starts_over_and_never_leaves_a_partial_file(self) -> None:
        self.lobby.files["/srv/big"] = BINARY
        dest = self.local("big")
        self.lobby.script = ["cut_download"]
        self.assertEqual(self.client.files.download_file("my-site", "/srv/big", dest), len(BINARY))
        self.assertEqual(pathlib.Path(dest).read_bytes(), BINARY)

        pathlib.Path(dest).write_bytes(b"kept")
        os.chmod(dest, 0o640)
        self.lobby.script = ["cut_download"] * 3
        with self.assertRaises(DownloadCutError):
            self.client.files.download_file("my-site", "/srv/big", dest)
        self.assertEqual(pathlib.Path(dest).read_bytes(), b"kept")
        self.assertEqual(os.listdir(self.dir.name), ["big"])

        with self.assertRaises(NotFoundError):
            self.client.files.download_file("my-site", "/srv/none", dest)
        self.assertEqual(pathlib.Path(dest).read_bytes(), b"kept")
        self.assertEqual(os.listdir(self.dir.name), ["big"])

        self.client.files.download_file("my-site", "/srv/big", dest)
        self.assertEqual(stat.S_IMODE(os.stat(dest).st_mode), 0o640)  # a replaced file keeps its permissions

    def test_a_proxy_answer_to_a_download_is_sent_again(self) -> None:
        self.lobby.files["/srv/f"] = b"data"
        self.lobby.script = ["proxy_502"]
        out = io.BytesIO()
        self.client.files.download("my-site", "/srv/f", out)
        self.assertEqual(out.getvalue(), b"data")
        self.assertEqual(len(self.lobby.seen), 2)

    def test_a_destination_that_fails_is_its_own_error(self) -> None:
        self.lobby.files["/srv/f"] = BINARY

        class Full(io.RawIOBase):
            def write(self, b: Any) -> int:
                raise OSError(28, "No space left on device")

        with self.assertRaisesRegex(OSError, "No space left"):
            self.client.files.download("my-site", "/srv/f", Full())
        self.assertEqual(len(self.lobby.seen), 1)

    def test_arguments_are_checked_before_anything_is_sent(self) -> None:
        with self.assertRaises(TypeError):
            self.client.files.upload("my-site", "/srv/x", "text")  # type: ignore[arg-type]
        with self.assertRaises(TypeError):
            self.client.files.upload("my-site", "/srv/x", 42)  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            self.client.files.upload("my-site", "", b"x")
        with self.assertRaises(ValueError):
            self.client.files.upload("my-site", "/srv/x", b"x", mode="rw-r--r--")
        with self.assertRaises(ValueError):
            self.client.files.upload("my-site", "/srv/x", b"x", mode=0o17777)
        with self.assertRaises(TypeError):
            self.client.files.download("my-site", "/srv/x", "out.bin")  # type: ignore[arg-type]
        self.assertEqual(self.lobby.seen, [])

    def test_errors_are_heavens(self) -> None:
        for e in (BusyError, DeniedError, DownloadCutError, NotFoundError, UnknownOutcomeError):
            self.assertTrue(issubclass(e, HeavenError))


if __name__ == "__main__":
    unittest.main()

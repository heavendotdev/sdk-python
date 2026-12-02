"""Files in a Computer: upload and download (docs/API.md, "Running
commands in a Computer").

They move through ``/v1/computer/exec`` as ``scp`` moves them: an upload
is the request body (``POST ...?upload=PATH``), answered with the file's
path and size once it is whole; a download is the answer's body (``GET
...?download=PATH``). Both stream, so a file of any size takes the same
memory. Each opens its own connection with ``http.client``. An upload asks
``Expect: 100-continue``, so a refusal (a missing Computer, a path it may
not write) arrives before any of the file is read or sent.
"""
from __future__ import annotations

import errno
import http.client
import io
import os
import secrets
import select
import socket
import ssl
import stat
import time
import urllib.parse
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, BinaryIO, Callable, Iterable, Iterator, List, Optional, Tuple, Union

from ._version import __version__
from .client import _NOTHING_CHANGED, _encode_query, _Lost, _NotSent
from .errors import HeavenError, UnavailableError, UnknownOutcomeError

if TYPE_CHECKING:
    from .client import Heaven, Response

#: What an upload sends: bytes, a binary file (read from where it stands),
#: or an iterable of bytes read to its end.
UploadSource = Union[bytes, bytearray, memoryview, BinaryIO, Iterable[bytes]]

# How long an upload waits for Heaven's "100 Continue" before sending the
# file anyway, as curl does, for a proxy that never sends one.
CONTINUE_TIMEOUT = 2.0

_BLOCK = 64 << 10


@dataclass(frozen=True)
class UploadResult:
    """An upload's answer: the file's path in the Computer and the bytes it now holds."""

    path: str
    bytes: int


class DownloadCutError(UnavailableError):
    """A download cut short after :attr:`bytes` arrived. Reading changes
    nothing in the Computer, so it can be sent again. :meth:`Files.download`
    has written those bytes to its destination, for the caller to discard;
    :meth:`Files.download_file` left the local file as it was."""

    def __init__(self, message: str, *, bytes: int) -> None:
        super().__init__(message)
        self.bytes = bytes


class Files:
    """Files in a Computer: ``client.files``. They need the ``exec``
    command and a running Computer, and act as the user a command runs as."""

    def __init__(self, client: "Heaven") -> None:
        self._client = client

    def upload(self, computer: str, path: str, source: UploadSource, *, mode: Union[int, str, None] = None) -> UploadResult:
        """Replace the file at ``path`` in ``computer`` with ``source``.

        Heaven writes beside the old file and renames over it once the
        bytes are whole, so a refused or broken upload leaves the old file
        as it was. ``mode`` (``0o644`` or ``"0644"``) sets its permissions;
        without it a file already there keeps its own.

        Repeating an upload is harmless, so one whose connection failed is
        sent again when its source can be read again: bytes, or a file that
        can seek. Any other source is read once: if it was sent whole and
        the answer was lost, :class:`~heaven.errors.UnknownOutcomeError`
        (read the file to see whether it changed); if it broke before then,
        :class:`~heaven.errors.UnavailableError`, and the file is unchanged.
        An error from the source itself is raised as it is.
        """
        query = {"computer": computer, "upload": _remote_path(path)}
        if mode is not None:
            query["mode"] = _file_mode(mode)
        body = _Source.of(source)
        target = _target(query)
        attempt = 0
        while True:
            try:
                data = self._send_upload(target, body).data or {}
                return UploadResult(path=str(data.get("path") or path), bytes=int(data.get("bytes") or 0))
            except _NotSent as e:
                err: HeavenError = UnavailableError(f"Could not connect to {self._client.base_url}: {e}. Nothing was sent.")
                retryable = True
            except _Lost as e:
                if body.whole:
                    err = UnknownOutcomeError(
                        f"{e} The upload to {path} on {computer} was sent whole, so whether the file was replaced "
                        "is unknown: read it to see, or send it again."
                    )
                elif body.started:
                    err = UnavailableError(f"{e} The upload to {path} on {computer} was cut short after {body.sent} bytes, so the file is unchanged.")
                else:
                    err = UnavailableError(f"{e} None of the file was sent, so it is unchanged.")
                retryable = body.replayable or not body.started
            except HeavenError as e:
                err = e
                if getattr(e, "_not_heavens", False):
                    retryable = False
                elif e.kind == "unknown":
                    retryable = body.replayable
                else:
                    retryable = e.kind in _NOTHING_CHANGED and (body.replayable or not body.started)
            if not retryable or attempt >= self._client.max_retries or not self._wait(err, attempt):
                raise err
            body.rewind()
            attempt += 1

    def upload_file(self, computer: str, local_path: Union[str, "os.PathLike[str]"], path: str, *, mode: Union[int, str, None] = None) -> UploadResult:
        """Replace the file at ``path`` in ``computer`` with the local file
        at ``local_path``, read as it is sent (and again if it is resent)."""
        with open(local_path, "rb") as f:
            return self.upload(computer, path, f, mode=mode)

    def download(self, computer: str, path: str, out: BinaryIO) -> int:
        """Write the file at ``path`` in ``computer`` to ``out`` (a binary
        file, or anything with ``write(bytes)``) as it arrives, and answer
        how many bytes it wrote.

        A missing or unreadable file is refused before any byte. A download
        cut short raises :class:`DownloadCutError` after ``out`` has the
        bytes that arrived: a caller that keeps them discards them then, or
        uses :meth:`download_file`. It is sent again only while no byte has
        arrived. An error from ``out`` itself is raised as it is.
        """
        if not callable(getattr(out, "write", None)):
            raise TypeError("out is where the file goes: a binary file, or anything with write(bytes).")
        return self._download(computer, path, out.write, None)

    def download_file(self, computer: str, path: str, local_path: Union[str, "os.PathLike[str]"]) -> int:
        """Write the file at ``path`` in ``computer`` to ``local_path`` and
        answer how many bytes it wrote.

        It writes beside ``local_path`` and renames over it only once the
        file is whole, so a refusal or a download cut short leaves a file
        already there as it was; one cut short starts over, up to the
        client's ``max_retries``. A replaced file keeps its permissions; a
        new one gets the umask's.
        """
        local = os.fspath(local_path)
        folder, name = os.path.split(os.path.abspath(local))
        part = os.path.join(folder, f".{name}.{secrets.token_hex(6)}.part")
        f = os.fdopen(os.open(part, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0), 0o666), "wb")
        placed = False
        try:

            def restart() -> None:
                f.seek(0)
                f.truncate()

            written = self._download(computer, path, f.write, restart)
            f.flush()
            os.fsync(f.fileno())
            try:
                os.chmod(part, stat.S_IMODE(os.stat(local).st_mode))
            except FileNotFoundError:
                pass
            f.close()
            os.replace(part, local)
            placed = True
            return written
        finally:
            if not placed:
                f.close()
                try:
                    os.unlink(part)
                except FileNotFoundError:
                    pass

    # The wire.

    def _download(self, computer: str, path: str, write: Callable[[bytes], Any], restart: Optional[Callable[[], None]]) -> int:
        target = _target({"computer": computer, "download": _remote_path(path)})
        attempt = 0
        while True:
            written = [0]
            try:
                return self._send_download(target, write, written)
            except _NotSent as e:
                err: HeavenError = UnavailableError(f"Could not connect to {self._client.base_url}: {e}. Nothing was sent.")
            except _Lost as e:
                if written[0]:
                    err = DownloadCutError(f"{e} The download of {path} from {computer} was cut short after {written[0]} bytes.", bytes=written[0])
                else:
                    err = UnavailableError(f"{e} A download changes nothing; send it again.")
            except HeavenError as e:
                err = e
            retryable = err.kind in _NOTHING_CHANGED and (written[0] == 0 or restart is not None)
            if not retryable or attempt >= self._client.max_retries or not self._wait(err, attempt):
                raise err
            if restart is not None:
                restart()
            attempt += 1

    def _wait(self, err: HeavenError, attempt: int) -> bool:
        """Wait before sending again, as the client does; False when the
        wait asked is longer than the client waits."""
        wait = float(err.retry_after) if err.retry_after is not None else min(0.5 * (2**attempt), 8.0)
        if wait > self._client.max_retry_wait:
            return False
        self._client._sleep(wait)
        return True

    def _send_upload(self, target: str, body: "_Source") -> "Response":
        conn = self._connect("POST", target, {"Content-Type": "application/octet-stream", "Transfer-Encoding": "chunked", "Expect": "100-continue"})
        try:
            head, send = _await_continue(conn.sock, CONTINUE_TIMEOUT)
            if send:
                try:
                    for chunk in body:
                        conn.send(b"%x\r\n%b\r\n" % (len(chunk), chunk))
                    conn.send(b"0\r\n\r\n")
                except _SourceFailed:
                    raise body.failed from None  # type: ignore[misc]  # the source's own error; the file is unchanged
                except (OSError, http.client.HTTPException) as e:
                    if isinstance(e, socket.timeout):
                        raise _Lost(f"Heaven took no more of the file for {self._client.timeout:g} s.") from e
                    # Heaven may have answered and closed: read what it said.
                    try:
                        return self._final(conn, "POST", target, head)
                    except _Lost:
                        raise _Lost(f"The connection failed: {e!r}.") from e
            return self._final(conn, "POST", target, head)
        finally:
            conn.close()

    def _send_download(self, target: str, write: Callable[[bytes], Any], written: List[int]) -> int:
        conn = self._connect("GET", target, {})
        try:
            try:
                resp = conn.getresponse()
            except (OSError, http.client.HTTPException) as e:
                raise _Lost(f"The connection failed: {e!r}.") from e
            if resp.status != 200:
                self._answer_of(resp, "GET", target)
                raise _Lost(f"HTTP {resp.status} without the file.")
            while True:
                try:
                    chunk = resp.read1(_BLOCK)  # what arrived, so a cut keeps it
                except (OSError, ValueError, http.client.HTTPException) as e:
                    # A chunked answer that ends before its last chunk: the
                    # host stopped. Never taken for the whole file.
                    raise _Lost(f"The connection failed: {e!r}.") from e
                if not chunk:
                    return written[0]
                write(chunk)
                written[0] += len(chunk)
        finally:
            conn.close()

    def _connect(self, method: str, target: str, extra: dict) -> http.client.HTTPConnection:
        """A connection with the request's headers sent, and none of the file."""
        origin = urllib.parse.urlsplit(self._client.base_url)
        cls = http.client.HTTPSConnection if origin.scheme == "https" else http.client.HTTPConnection
        conn = cls(origin.hostname or "", origin.port, timeout=self._client.timeout)
        headers = {
            "Authorization": "Bearer " + self._client._api_key,
            "Accept": "application/json",
            "User-Agent": f"heaven-python/{__version__}",
            **extra,
        }
        try:
            conn.putrequest(method, target, skip_accept_encoding=True)
            for name, value in headers.items():
                conn.putheader(name, value)
            conn.endheaders()
        except (OSError, http.client.HTTPException) as e:
            # Nothing changes without the file's last chunk, so even a
            # failure after connecting sent nothing that counts.
            conn.close()
            raise _NotSent(str(e)) from e
        return conn

    def _final(self, conn: http.client.HTTPConnection, method: str, target: str, head: bytes) -> "Response":
        """The final answer, read on from where the wait for 100 Continue stopped."""
        resp = http.client.HTTPResponse(_Replayed(head, conn.sock), method=method)  # type: ignore[arg-type]
        try:
            resp.begin()
        except (OSError, http.client.HTTPException) as e:
            resp.close()
            raise _Lost(f"The connection failed: {e!r}.") from e
        return self._answer_of(resp, method, target)

    def _answer_of(self, resp: http.client.HTTPResponse, method: str, target: str) -> "Response":
        """A whole answer as the client reads one: Heaven's data or refusal,
        a redirect not followed, or :class:`_Lost` for one not Heaven's."""
        try:
            raw = resp.read(1 << 20)
        except (OSError, ValueError, http.client.HTTPException) as e:
            raise _Lost(f"The answer was cut short: {e!r}.") from e
        finally:
            resp.close()
        return self._client._answer(method, self._client.base_url + target, resp.status, resp.headers, raw)


class _SourceFailed(Exception):
    """The upload's source raised; :attr:`_Source.failed` holds its error."""


_END = object()


class _Source:
    """An upload's bytes as they are sent, counting them, and whether the
    source can be read again from where it began."""

    def __init__(self, read: Callable[[], Any], rewind: Optional[Callable[[], Any]]) -> None:
        self._read = read  # the next chunk, or _END
        self._rewind = rewind
        self.replayable = rewind is not None
        self.started = False
        self.whole = False
        self.sent = 0
        self.failed: Optional[Exception] = None

    @classmethod
    def of(cls, source: Any) -> "_Source":
        if isinstance(source, str):
            raise TypeError("An upload's source is bytes or a binary file, not str: encode it first (text.encode()).")
        if isinstance(source, (bytes, bytearray, memoryview)):
            source = io.BytesIO(source)
        if callable(getattr(source, "read", None)):
            fp = source
            start: Optional[int] = None
            try:
                if fp.seekable():
                    start = fp.tell()
            except (AttributeError, OSError, ValueError):
                start = None
            return cls(lambda: fp.read(_BLOCK) or _END, (lambda: fp.seek(start)) if start is not None else None)
        if isinstance(source, Iterable):
            chunks = iter(source)
            return cls(lambda: next(chunks, _END), None)
        raise TypeError("An upload's source is bytes, a binary file, or an iterable of bytes.")

    def rewind(self) -> None:
        if self._rewind is not None and self.started:
            self._rewind()
            self.started, self.whole, self.sent = False, False, 0

    def __iter__(self) -> Iterator[bytes]:
        self.started = True
        while True:
            try:
                chunk = self._read()
                if chunk is _END:
                    self.whole = True
                    return
                if not isinstance(chunk, (bytes, bytearray, memoryview)):
                    raise TypeError(f"An upload's source gave {type(chunk).__name__}, not bytes: open a file with 'rb'.")
            except Exception as e:
                self.failed = e
                raise _SourceFailed() from e
            if len(chunk):  # an empty chunk would end the body
                self.sent += len(chunk)
                yield bytes(chunk)


def _await_continue(sock: Any, wait: float) -> Tuple[bytes, bool]:
    """Wait up to ``wait`` seconds for Heaven to answer ``Expect:
    100-continue``. Answers the bytes read that belong to the final answer,
    and whether to send the file: yes after 100 Continue or when nothing
    came in time; no when the final answer (a refusal) came first, or the
    connection ended."""
    deadline = time.monotonic() + wait
    got = b""
    timeout = sock.gettimeout()
    sock.setblocking(False)
    try:
        while True:
            end = got.find(b"\r\n\r\n")
            if end >= 0:
                parts = got[:end].split(b"\r\n", 1)[0].split(None, 2)
                if len(parts) >= 2 and parts[0].startswith(b"HTTP/") and parts[1].isdigit() and parts[1][:1] == b"1":
                    got = got[end + 4 :]
                    if parts[1] == b"100":
                        return got, True
                    continue  # another interim answer
                return got, False
            left = deadline - time.monotonic()
            if left <= 0:
                return got, True
            pending = isinstance(sock, ssl.SSLSocket) and sock.pending()
            if not pending and not select.select([sock], [], [], left)[0]:
                continue
            try:
                data = sock.recv(_BLOCK)
            except (ssl.SSLWantReadError, ssl.SSLWantWriteError, BlockingIOError, InterruptedError):
                continue
            except OSError as e:
                if e.errno in (errno.EAGAIN, errno.EWOULDBLOCK):
                    continue
                return got, False  # reset: reading the answer says so
            if not data:
                return got, False  # closed: reading the answer says so
            got += data
    finally:
        sock.settimeout(timeout)


class _Replayed:
    """The connection's socket as ``http.client`` reads an answer from it,
    starting with bytes already read."""

    def __init__(self, head: bytes, sock: socket.socket) -> None:
        self._head = head
        self._sock = sock

    def makefile(self, mode: str, *args: Any, **kwargs: Any) -> io.BufferedReader:
        return io.BufferedReader(_Prefixed(self._head, self._sock.makefile("rb", buffering=0)))


class _Prefixed(io.RawIOBase):
    def __init__(self, head: bytes, rest: Any) -> None:
        self._head = head
        self._rest = rest

    def readable(self) -> bool:
        return True

    def readinto(self, b: Any) -> int:
        if self._head:
            n = min(len(b), len(self._head))
            b[:n] = self._head[:n]
            self._head = self._head[n:]
            return n
        return self._rest.readinto(b)

    def close(self) -> None:
        self._rest.close()
        super().close()


def _target(query: dict) -> str:
    return "/v1/computer/exec?" + _encode_query(query)


def _remote_path(path: str) -> str:
    if not isinstance(path, str) or not path:
        raise ValueError("A file's path in the Computer is needed, such as /srv/app.tar.")
    return path


def _file_mode(mode: Union[int, str]) -> str:
    text = format(mode, "04o") if isinstance(mode, int) and not isinstance(mode, bool) else mode
    if not isinstance(text, str) or not (1 <= len(text) <= 4) or any(c not in "01234567" for c in text):
        raise ValueError(f"mode is the file's permissions in octal, such as 0o644 or '0644', not {mode!r}.")
    return text

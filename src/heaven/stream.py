"""Streamed commands: a command's output as it is written (docs/API.md,
"Running commands in a Computer").

``POST /v1/computer/exec`` with ``Accept: application/x-ndjson`` answers
lines ``{"stdout":BASE64}`` and ``{"stderr":BASE64}`` as the command writes,
then ``{"exit_code":N}``, or ``{"error":MESSAGE}`` when no exit status
arrived. A refusal before the command starts is the ordinary JSON error.
"""
from __future__ import annotations

import base64
import binascii
import http.client
import json
import socket
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, BinaryIO, Dict, Iterator, Optional

from ._version import __version__
from .errors import HeavenError, UnavailableError, UnknownOutcomeError, error_from_body

if TYPE_CHECKING:
    from .client import Heaven

#: How long a streamed command is waited for, from sending it to its exit
#: status: the lobby stops one after an hour, and the minute more lets its
#: last line arrive.
STREAM_TIMEOUT = 3660.0

# The longest line read; the lobby's are at most about 44 KiB.
_MAX_LINE = 16 << 20


class ExecStreamError(UnknownOutcomeError):
    """A streamed command began, but its exit status never arrived: whether
    it finished is unknown, and it is never run again for you. Check the
    Computer before running it again.

    ``from_heaven`` is true when the lobby ended the stream with its error
    line (``message`` is its own), and false when the stream was cut,
    unreadable, past its timeout or closed first.
    """

    def __init__(self, message: str, *, from_heaven: bool, heaven_request_id: Optional[str] = None) -> None:
        super().__init__(message, status=200, heaven_request_id=heaven_request_id)
        self.from_heaven = from_heaven


@dataclass(frozen=True)
class OutputChunk:
    """A piece of a command's output, as it was written: not necessarily
    whole lines or characters. ``stream`` is ``"stdout"`` or ``"stderr"``."""

    stream: str
    data: bytes

    @property
    def text(self) -> str:
        """``data`` as UTF-8, undecodable bytes replaced."""
        return self.data.decode("utf-8", "replace")


class ExecStream:
    """A command running in a Computer: :meth:`heaven.Heaven.exec_stream`.

    Iterate it for its output, one :class:`OutputChunk` at a time, then read
    :attr:`exit_code`; or let :meth:`copy_to` do both. Use it in a ``with``
    block: leaving the block before the exit status ends the request, which
    stops the command. A non-zero exit is the answer, not an exception. A
    stream that ends without an exit status raises :class:`ExecStreamError`
    while it is read.
    """

    def __init__(self, response: http.client.HTTPResponse, deadline: float, timeout: float) -> None:
        self._resp = response
        self._deadline = deadline
        self._timeout = timeout
        self._exit_code: Optional[int] = None
        self._failure: Optional[ExecStreamError] = None
        self._closed = False
        self._iterated = False
        self.heaven_request_id: Optional[str] = response.headers.get("Heaven-Request-Id")

    def __enter__(self) -> "ExecStream":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def __repr__(self) -> str:
        state = f"exit_code={self._exit_code}" if self._exit_code is not None else "failed" if self._failure else "running"
        return f"ExecStream({state})"

    @property
    def exit_code(self) -> int:
        """The command's exit status, once its output has been read to the
        end. Raises :class:`ExecStreamError` if the stream ended without one."""
        if self._failure is not None:
            raise self._failure
        if self._exit_code is not None:
            return self._exit_code
        if self._closed:
            raise self._fail(self._lost(""), False)
        raise RuntimeError("Read the output to its end first (iterate it, or copy_to).")

    def __iter__(self) -> Iterator[OutputChunk]:
        if self._iterated:
            raise RuntimeError("An ExecStream is read once.")
        self._iterated = True
        return self._chunks()

    def copy_to(self, stdout: BinaryIO, stderr: BinaryIO) -> int:
        """Write the output to ``stdout`` and ``stderr`` (binary files) as
        it arrives, flushing each piece, and answer the exit status."""
        for chunk in self:
            out = stderr if chunk.stream == "stderr" else stdout
            out.write(chunk.data)
            out.flush()
        return self.exit_code

    def close(self) -> None:
        """End the request. Before the exit status arrives, that stops the
        command, and whether it finished is unknown. Another thread may
        call it to end a read that is waiting."""
        self._closed = True
        sock = _socket(self._resp)
        if sock is not None and self._exit_code is None:
            try:
                sock.shutdown(socket.SHUT_RDWR)  # wakes a read waiting in another thread
            except OSError:
                pass
        self._resp.close()

    def _chunks(self) -> Iterator[OutputChunk]:
        try:
            while True:
                if self._failure is not None:
                    raise self._failure
                if self._closed:
                    raise self._fail(self._lost(""), False)
                left = self._deadline - time.monotonic()
                if left <= 0:
                    raise self._fail(self._timed_out(), False)
                sock = _socket(self._resp)
                if sock is not None:
                    sock.settimeout(left)
                try:
                    raw = self._resp.readline(_MAX_LINE + 1)
                except socket.timeout:
                    raise self._fail(self._timed_out(), False) from None
                except (OSError, ValueError, http.client.HTTPException) as e:
                    raise self._fail(self._lost(f"The stream was cut: {e!r}."), False) from e
                if not raw:
                    raise self._fail(self._lost("The stream ended without the command's exit status."), False)
                if not raw.endswith(b"\n"):
                    raise self._fail(self._lost("The stream ended in the middle of a line."), False)
                if not raw.strip():
                    continue
                try:
                    line = json.loads(raw)
                except ValueError:
                    raise self._fail(self._lost("A line of the stream could not be read."), False) from None
                if not isinstance(line, dict):
                    raise self._fail(self._lost("A line of the stream could not be read."), False)
                chunk = _chunk(line)
                if chunk is False:
                    raise self._fail(self._lost("A line of the stream could not be read."), False)
                if isinstance(chunk, OutputChunk):
                    yield chunk
                    continue
                code = line.get("exit_code")
                if isinstance(code, int) and not isinstance(code, bool):
                    self._exit_code = code
                    self._resp.close()
                    return
                if isinstance(line.get("error"), str):
                    raise self._fail(line["error"], True)
                # A line this SDK does not know yet: skipped.
        finally:
            if self._exit_code is None and self._failure is None:
                # The caller stopped reading (break, an exception, the
                # generator closed): end the request, and the command.
                self.close()

    def _fail(self, message: str, from_heaven: bool) -> ExecStreamError:
        self._failure = ExecStreamError(message, from_heaven=from_heaven, heaven_request_id=self.heaven_request_id)
        self._resp.close()
        return self._failure

    def _lost(self, reason: str) -> str:
        if self._closed:
            reason = "The stream was closed before the command's exit status arrived."
        return f"{reason} Whether the command finished is unknown: check the Computer before running it again."

    def _timed_out(self) -> str:
        return self._lost(f"No exit status within the stream's timeout ({self._timeout:g} s).")


def _chunk(line: Dict[str, Any]) -> Any:
    """The output a line carries, None for another line, or False if it is unreadable."""
    for stream in ("stdout", "stderr"):
        if stream in line:
            value = line[stream]
            if not isinstance(value, str):
                return False
            try:
                return OutputChunk(stream, base64.b64decode(value, validate=True))
            except (binascii.Error, ValueError):
                return False
    return None


def _socket(resp: http.client.HTTPResponse) -> Optional[socket.socket]:
    # http.client keeps the connection's socket beneath its reader.
    return getattr(getattr(getattr(resp, "fp", None), "raw", None), "_sock", None)


def open_exec_stream(client: "Heaven", computer: str, command: str, stdin: Optional[bytes], timeout: float) -> ExecStream:
    """Send exec asking for the stream; answer it once it begins, or raise
    the refusal that came instead. It is sent once."""
    from .client import _OPENER, EXEC_JSON_STDIN_LIMIT, _encode_query

    deadline = time.monotonic() + timeout
    url = client.base_url + "/v1/computer/exec"
    headers = {
        "Authorization": "Bearer " + client._api_key,
        "Accept": "application/x-ndjson",
        "User-Agent": f"heaven-python/{__version__}",
    }
    if stdin is not None and len(stdin) > EXEC_JSON_STDIN_LIMIT:
        url += "?" + _encode_query({"computer": computer, "command": command})
        data = bytes(stdin)
        headers["Content-Type"] = "application/octet-stream"
    else:
        body: Dict[str, Any] = {"computer": computer, "command": command}
        if stdin is not None:
            body["stdin"] = base64.b64encode(stdin).decode("ascii")
        data = json.dumps(body, separators=(",", ":")).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method="POST")
    may_have_run = " The command may have run: check inside the Computer before running it again."
    try:
        resp = _OPENER.open(req, timeout=timeout)
    except urllib.error.HTTPError as e:
        try:
            raise _refusal(e.code, e.headers, e.read(1 << 20), url, may_have_run) from None
        except (OSError, http.client.HTTPException) as cut:
            raise UnknownOutcomeError(f"The answer was cut short: {cut!r}.{may_have_run}") from cut
        finally:
            e.close()
    except urllib.error.URLError as e:
        if isinstance(e.reason, (ConnectionRefusedError, socket.gaierror)):
            raise UnavailableError(f"Could not connect to {client.base_url}: {e.reason}. Nothing was sent.") from e
        raise UnknownOutcomeError(f"The connection failed: {e.reason}.{may_have_run}") from e
    except (OSError, http.client.HTTPException) as e:
        raise UnknownOutcomeError(f"The connection failed: {e!r}.{may_have_run}") from e
    media = (resp.headers.get("Content-Type") or "").split(";")[0].strip().lower()
    if resp.status == 200 and media == "application/x-ndjson":
        return ExecStream(resp, deadline, timeout)
    try:
        raise _refusal(resp.status, resp.headers, resp.read(1 << 20), url, may_have_run)
    finally:
        resp.close()


def _refusal(status: int, headers: Any, raw: bytes, url: str, may_have_run: str) -> HeavenError:
    """The error for an answer that is not the stream: the lobby's refusal,
    a redirect, or an answer that is not Heaven's."""
    heaven_id = headers.get("Heaven-Request-Id")
    where = url.split("?")[0]
    if 300 <= status < 400:
        return HeavenError(
            f"HTTP {status} from {where}: a redirect to {headers.get('Location') or 'nowhere'!r}, not followed. "
            "Point base_url at the deployment's own origin.",
            kind="redirect",
            status=status,
            heaven_request_id=heaven_id,
        )
    try:
        envelope = json.loads(raw) if raw else None
    except ValueError:
        envelope = None
    if isinstance(envelope, dict) and isinstance(envelope.get("error"), dict):
        return error_from_body(envelope["error"], status=status, heaven_request_id=heaven_id)
    return UnknownOutcomeError(f"HTTP {status} from {where} without Heaven's answer or a stream.{may_have_run}", status=status, heaven_request_id=heaven_id)

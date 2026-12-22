"""The HTTP client for Heaven sandboxes."""
from __future__ import annotations

import gzip
import http.client
import ipaddress
import json
import os
import random
import socket
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from typing import Any, Callable, Dict, Mapping, Optional, Tuple

from ._login import project_login
from ._version import __version__
from .errors import HeavenError

DEFAULT_DOMAIN = "heaven.dev"

# The longest wait that the SDK does between two tries, in seconds.
_MAX_RETRY = 60
# How long a wait, a stream or a copy goes on without an answer, to outlast a
# lost connection or a release of ours.
RECONNECT = 300.0


class _Again(Exception):
    """The same request can be sent again. ``error`` is for the last try."""

    def __init__(self, error: HeavenError) -> None:
        super().__init__(error.message)
        self.error = error


class Heaven:
    """A client for Linux sandboxes. Use ``sandboxes``.

    Args:
        api_key: a project key. Defaults to ``HEAVEN_API_KEY``. A client
            without a key or address uses the project saved by
            ``hvn auth login``.
        domain: defaults to ``HEAVEN_DOMAIN``, else ``heaven.dev``.
        base_url: the whole origin, instead of ``domain``. ``http://`` is
            accepted only for a loopback address in tests.
        timeout: seconds for one answer, before any wait that the request
            asks for. Defaults to 90 for sandbox files and 60 otherwise.
        max_retries: how many more times a request is sent when Heaven is
            busy or restarting, or when the connection is lost. A change
            always carries the same idempotency key, so it is never done
            twice. Waits, streams and copies that have begun go on for up to
            5 minutes.
    """

    def __init__(self, api_key: Optional[str] = None, *, domain: Optional[str] = None, base_url: Optional[str] = None,
                 timeout: Optional[float] = None, max_retries: int = 3) -> None:
        key = api_key if api_key is not None else os.environ.get("HEAVEN_API_KEY")
        self._login: Optional[Tuple[str, str, str]] = None
        if key is None and base_url is None and domain is None:
            self._login = project_login()
            base_url, key = self._login[0], self._login[1]
        elif not key:
            raise ValueError("Pass api_key or set HEAVEN_API_KEY.")
        if base_url is None:
            base_url = "https://" + (domain or os.environ.get("HEAVEN_DOMAIN") or DEFAULT_DOMAIN)
        self.base_url = _checked_origin(base_url)
        self.timeout = 60.0 if timeout is None else timeout
        self._file_timeout = 90.0 if timeout is None else timeout
        self.max_retries = max_retries
        self._api_key = key
        from .sandboxes import Sandboxes

        self.sandboxes = Sandboxes(self)

    def __repr__(self) -> str:
        return f"Heaven(base_url={self.base_url!r})"

    @staticmethod
    def new_idempotency_key() -> str:
        """A new key for a change. Make it before you send the change, and
        save it if you may need to send it again."""
        return str(uuid.uuid4())

    def preview_headers(self) -> Dict[str, str]:
        """The headers for a program that opens a private preview. The
        project key needs the ``preview`` permission, and the app never sees
        it. When the app redirects to another site, the answer has that
        address in ``Heaven-Location`` and no ``Location``, so the key does
        not go there::

            web = box.preview(3000)
            requests.get(web["origin"] + "/health", headers=client.preview_headers())
        """
        if self._login:
            raise ValueError("A private preview needs a project key. Set HEAVEN_API_KEY to one with the preview "
                             "permission. Your hvn sign-in opens previews only in a browser.")
        return {"Heaven-Api-Key": self._api_key}

    def request(self, method: str, path: str, *, query: Optional[Mapping[str, Any]] = None,
                body: Optional[Mapping[str, Any]] = None, content: Optional[bytes] = None,
                idempotency_key: Optional[str] = None) -> Any:
        """Send one request and return its decoded answer, or raise a
        :class:`HeavenError`. Every other method is built on it.

        ``path`` is an address of the API such as ``/v2/sandboxes``. ``body``
        is sent as JSON, and ``content`` as raw bytes.
        """
        return self._request(method, path, query=query, body=body, content=content, idempotency_key=idempotency_key)

    def _request(self, method: str, path: str, *, query: Optional[Mapping[str, Any]] = None,
                 body: Optional[Mapping[str, Any]] = None, content: Optional[bytes] = None,
                 idempotency_key: Optional[str] = None, hold: int = 0,
                 remaining: Optional[Callable[[], float]] = None, reconnect: float = 0) -> Any:
        """``hold`` is how long Heaven may hold the answer. ``remaining`` is
        what is left of a wait, and raises when nothing is. ``reconnect`` is
        how long to go on after ``max_retries``."""
        method = method.upper()
        url = self.base_url + _checked_path(path)
        fields = {k: v for k, v in (query or {}).items() if v is not None}
        if self._login:
            if fields.get("project", self._login[2]) != self._login[2]:
                raise ValueError("Choose the project with hvn project use.")
            fields["project"] = self._login[2]
        if fields:
            url += "?" + urllib.parse.urlencode(fields)
        headers = {
            "Authorization": "Bearer " + self._api_key,
            "Accept": "application/json",
            "Accept-Encoding": "gzip",
            "User-Agent": f"heaven-python/{__version__}",
        }
        key = None if method == "GET" else idempotency_key or self.new_idempotency_key()
        if key is not None:
            headers["Idempotency-Key"] = key
        data = content
        if body is not None:
            data = json.dumps(body, separators=(",", ":")).encode()
            headers["Content-Type"] = "application/json"
        elif content is not None:
            headers["Content-Type"] = "application/octet-stream"
        timeout = (self._file_timeout if _carries_file(path) else self.timeout) + hold
        raw = method == "GET" and _carries_file(path)
        attempt = 0
        lost = None
        while True:
            try:
                budget = min(timeout, remaining()) if remaining else timeout
                req = urllib.request.Request(url, data=data, headers=headers, method=method)
                return _send(req, key, budget, raw)
            except _Again as again:
                error = again.error
            asked = error.retry_after_seconds or 0
            lost = time.monotonic() if lost is None else lost
            if asked > _MAX_RETRY or attempt >= self.max_retries and time.monotonic() - lost >= reconnect:
                # The end of a wait explains a read that failed because of it.
                if remaining:
                    remaining()
                raise error
            # Callers that were refused together must not come back together.
            delay = asked + min(0.5 * 2**min(attempt, 4), 5.0) * (0.5 + random.random())
            time.sleep(min(delay, remaining()) if remaining else delay)
            attempt += 1


def _send(req: urllib.request.Request, key: Optional[str], timeout: float, raw: bool) -> Any:
    try:
        with _OPENER.open(req, timeout=timeout) as resp:
            status, headers, body = resp.status, resp.headers, resp.read()
    except urllib.error.HTTPError as e:
        status, headers = e.code, e.headers
        try:
            body = e.read()
        except (OSError, http.client.HTTPException):
            body = b""
        finally:
            e.close()
    except (OSError, http.client.HTTPException) as e:  # refused, reset, timed out, closed early
        reason = getattr(e, "reason", e)
        why = "Heaven did not answer in time." if isinstance(reason, (TimeoutError, socket.timeout)) else "The connection to Heaven failed."
        raise _Again(_no_answer(why, key)) from e
    try:
        if (headers.get("Content-Encoding") or "").lower() == "gzip":
            body = gzip.decompress(body)
        if raw and status == 200:
            return body
        answer = json.loads(body)
    except (ValueError, OSError, EOFError):
        answer = None
    if 200 <= status < 300 and isinstance(answer, dict):
        return answer
    problem = answer.get("error") if isinstance(answer, dict) else None
    if isinstance(problem, dict) and isinstance(problem.get("code"), str) and isinstance(problem.get("message"), str):
        error = HeavenError(problem["message"], code=problem["code"], status=status, idempotency_key=key,
                            **{name: problem.get(name) for name in ("field", "permission", "state", "run", "limit",
                                                                    "missing_micros", "retry_after_seconds")})
        # This field alone says that the same request can be sent again.
        if error.retry_after_seconds is not None:
            raise _Again(error)
        raise error
    # A proxy's page, or an answer that was cut short.
    error = _no_answer(f"HTTP {status} came back without an answer from Heaven.", key, status)
    if 200 <= status < 300 or status in (502, 503, 504):
        raise _Again(error)
    raise error


def _no_answer(why: str, key: Optional[str], status: Optional[int] = None) -> HeavenError:
    # A read changed nothing. A change may have been made before its answer
    # was lost.
    then = "Try again in a moment."
    if key is not None:
        then = (f"The change may or may not have been made. Send it again with idempotency key {key} to find out. "
                "It is never made twice.")
    return HeavenError(f"{why} {then}", code="no_answer", status=status, idempotency_key=key)


class _NoRedirects(urllib.request.HTTPRedirectHandler):
    """Answers a 3xx as it is, never following it."""

    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


# Redirects off, and no handlers beyond the defaults that send and read.
_OPENER = urllib.request.build_opener(_NoRedirects())


def _checked_path(path: str) -> str:
    """A path on the client's own origin: absolute, with no scheme, host,
    query, fragment or dot segment of its own."""
    if (
        not path.startswith("/")
        or path.startswith("//")
        or any(c in path for c in "?#\\@%")
        or any(ord(c) <= 0x20 or ord(c) == 0x7F for c in path)
        or any(seg in (".", "..") for seg in path.split("/"))
    ):
        raise ValueError(f"{path!r} is not a path on the origin, such as /v2/sandboxes.")
    return path


def _carries_file(path: str) -> bool:
    """Requests with a file in them get more time. A GET answers raw bytes."""
    parts = path.split("/")
    return len(parts) == 5 and parts[1:3] == ["v2", "sandboxes"] and parts[4] in ("files", "transfer")


def _checked_origin(base_url: str) -> str:
    parsed = urllib.parse.urlsplit(base_url)
    if (
        parsed.scheme not in ("https", "http")
        or not parsed.hostname
        or parsed.username is not None
        or parsed.path not in ("", "/")
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError(f"base_url must be an origin, https://HOST[:PORT], not {base_url!r}.")
    if parsed.scheme == "http" and not _is_loopback(parsed.hostname):
        raise ValueError("http:// would send the credential in the clear; use https:// (http:// is for loopback tests).")
    return f"{parsed.scheme}://{parsed.netloc}"


def _is_loopback(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False

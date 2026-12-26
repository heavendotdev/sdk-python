"""The HTTP client for Heaven sandboxes."""
from __future__ import annotations

import asyncio
import base64
import gzip
import http.client
import ipaddress
import json
import math
import os
import platform
import random
import socket
import ssl
import sys
import time
import urllib.parse
import urllib.request
import uuid
import weakref
from typing import Any, Callable, Coroutine, Dict, List, Mapping, Optional, Tuple, TypeVar

from . import _contract, _wire
from ._login import project_login
from ._version import __version__
from .errors import HeavenError

DEFAULT_DOMAIN = "heaven.dev"

# The longest wait that the SDK does between two tries, in seconds.
_MAX_RETRY = 60
# How long a wait, a stream or a copy goes on without an answer, to outlast a
# lost connection or a release of ours.
RECONNECT = 300.0
# How long a caller that is cancelled still waits for one thing that must not
# stay in doubt, such as the answer to a create or a delete, in seconds.
GRACE = 10.0
# The most idle connections that a client keeps: as many as commands can run
# in one sandbox at once.
_KEEP = 16
# How long an idle connection is kept, in seconds, as in Go. A router can
# forget a quiet connection without a word, and a request on it would wait
# for its timeout.
_IDLE = 90.0
_T = TypeVar("_T")


class _Again(Exception):
    """The same request can be sent again. ``error`` is for the last try."""

    def __init__(self, error: HeavenError) -> None:
        super().__init__(error.message)
        self.error = error


def _about(env: Mapping[str, str]) -> Dict[str, str]:
    """The headers that say which SDK, system, Python and coding agent send a
    request, or only the SDK after ``DO_NOT_TRACK``."""
    sdk = f"heaven-python/{__version__}"
    if env.get("DO_NOT_TRACK", "0") not in ("", "0"):
        return {"User-Agent": sdk, "DNT": "1"}
    words = [sys.platform, platform.machine(), "python/" + ".".join(map(str, sys.version_info[:3]))]
    words += [name for variable, name in _contract.AGENTS if env.get(variable)][:1]
    return {"User-Agent": f"{sdk} ({'; '.join(words)})"}


class _Client:
    """What the clients share: whom they speak for, where, and for how long."""

    def __init__(self, api_key: Optional[str], domain: Optional[str], base_url: Optional[str],
                 timeout: Optional[float], max_retries: int) -> None:
        key = api_key if api_key is not None else os.environ.get("HEAVEN_API_KEY")
        if key is not None:
            # A key read from a file often ends in a newline. An error about
            # any other character must not repeat the key.
            key = key.strip()
            if any(not "!" <= c <= "~" for c in key):
                raise ValueError("The project key has a space or another character that keys do not have. "
                                 "Copy the key again.")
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
        self._about = _about(os.environ)

    def __repr__(self) -> str:
        return f"{type(self).__name__}(base_url={self.base_url!r})"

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
        # Some sites refuse urllib's own User-Agent.
        return {"Heaven-Api-Key": self._api_key, "User-Agent": f"heaven-python/{__version__}"}


class Heaven(_Client):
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
            busy or restarting, or when the connection is lost. Defaults
            to 5, which outlasts a restart of the API. A change always
            carries the same idempotency key, so it is never done twice. Waits, streams and copies that have begun go on for up to
            5 minutes.

    The client keeps up to 16 connections open for the next requests, and
    threads can share it. ``HTTPS_PROXY``, ``NO_PROXY`` and the system's
    proxy settings are read when it is made. ``close()`` closes the
    connections. In an event loop, use :class:`AsyncHeaven`.
    """

    def __init__(self, api_key: Optional[str] = None, *, domain: Optional[str] = None, base_url: Optional[str] = None,
                 timeout: Optional[float] = None, max_retries: int = 5) -> None:
        super().__init__(api_key, domain, base_url, timeout, max_retries)
        self._connections = _Connections(self.base_url, _proxy(self.base_url))
        from .sandboxes import Sandboxes

        self.sandboxes = Sandboxes(self)

    def close(self) -> None:
        """Close the connections that the client keeps open. It can still be
        used, and then opens new ones."""
        self._connections.close()

    def request(self, method: str, path: str, *, query: Optional[Mapping[str, Any]] = None,
                body: Optional[Mapping[str, Any]] = None, content: Optional[bytes] = None,
                idempotency_key: Optional[str] = None) -> Any:
        """Send one request and return its decoded answer, or raise a
        :class:`HeavenError`. Every other method is built on it.

        ``path`` is an address of the API such as ``/v2/sandboxes``. ``body``
        is sent as JSON, and ``content`` as raw bytes.
        """
        return block(request(BLOCKING, self, method, path, query=query, body=body, content=content,
                             idempotency_key=idempotency_key))

    def _exchange(self, call: _Call) -> Any:
        budget = call.budget()
        try:
            status, headers, body = self._connections.send(call.method, call.target, call.data, call.headers, budget, call.unsure)
        except (OSError, http.client.HTTPException) as e:  # refused, reset, timed out, closed early
            raise call.lost(isinstance(e, (TimeoutError, socket.timeout)), e) from e
        return call.read(status, headers.get("Content-Encoding"), body)


# The rules for requests, waits, streams and copies are coroutines that take
# the way to wait as their first argument, so each rule exists once. BLOCKING
# never suspends one, and `block` takes it to its end without an event loop.


class _Blocking:
    """Waits by blocking the thread."""

    #: Whether what a callback returns can be awaited.
    suspends = False
    #: Whether an exec that is cancelled on its way also ends its command.
    #: The methods of ``Heaven`` have always left it running.
    adopts = False

    async def exchange(self, client: Any, call: _Call) -> Any:
        return client._exchange(call)

    async def sleep(self, seconds: float) -> None:
        time.sleep(seconds)

    async def accepted(self, sending: Coroutine[Any, Any, _T]) -> Tuple[Optional[_T], Optional[BaseException]]:
        """The answer to a request that makes something, and the
        cancellation that came while the request was on its way. There is no
        answer when it is not known what the request did."""
        return await sending, None

    async def finished(self, work: Coroutine[Any, Any, _T]) -> _T:
        """Do ``work`` to its end, also when the caller is cancelled. It has
        ``GRACE`` seconds from then on."""
        return await work


class _Threads(_Blocking):
    """Waits in an event loop. Each request of a :class:`Heaven` takes a
    thread while it is under way."""

    suspends = True

    async def exchange(self, client: Any, call: _Call) -> Any:
        return await asyncio.to_thread(client._exchange, call)

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds)

    async def accepted(self, sending: Coroutine[Any, Any, _T]) -> Tuple[Optional[_T], Optional[BaseException]]:
        task = asyncio.ensure_future(sending)
        cancelled = await outlast(task, GRACE)
        if cancelled is None:
            return task.result(), None
        if not task.cancelled():
            error = task.exception()
            if error is None:
                return task.result(), cancelled
            if not isinstance(error, HeavenError) or not error.outcome_unknown:
                raise cancelled  # Heaven refused it, or it never went out.
        return None, cancelled

    async def finished(self, work: Coroutine[Any, Any, _T]) -> _T:
        task = asyncio.ensure_future(work)
        cancelled = await outlast(task, GRACE)
        if cancelled is not None and not task.cancelled() and task.exception() is None:
            raise cancelled
        return task.result()


class _Native(_Threads):
    """Waits in an event loop, also for the requests, which are those of an
    :class:`AsyncHeaven`."""

    adopts = True

    async def exchange(self, client: Any, call: _Call) -> Any:
        return await client._exchange(call)


BLOCKING, THREADS, NATIVE = _Blocking(), _Threads(), _Native()


async def outlast(task: asyncio.Future[Any], grace: float = math.inf) -> Optional[BaseException]:
    """Wait until ``task`` is done, and return the cancellation that came
    meanwhile. After one, ``task`` has ``grace`` seconds left before it is
    cancelled too. Unlike ``asyncio.shield`` this logs nothing that ``task``
    raises then."""
    loop = asyncio.get_running_loop()
    cancelled: Optional[BaseException] = None
    end = math.inf
    while not task.done():
        left = end - loop.time()
        if left <= 0:
            end = math.inf
            task.cancel()
        try:
            await asyncio.wait({task}, timeout=left if 0 < left < math.inf else None)
        except asyncio.CancelledError as error:
            if cancelled is None:
                cancelled, end = error, loop.time() + grace
    return cancelled


def block(work: Coroutine[Any, Any, _T]) -> _T:
    """The result of a coroutine that waits with ``BLOCKING``."""
    try:
        work.send(None)
    except StopIteration as done:
        result: _T = done.value
        return result
    work.close()
    raise RuntimeError("A blocking call tried to wait in an event loop.")


async def request(io: _Blocking, client: _Client, method: str, path: str, **options: Any) -> Any:
    """Send one request, again if need be, and return its decoded answer.
    :class:`_Call` has the options."""
    call = _Call(client, method, path, **options)
    while True:
        try:
            return await io.exchange(client, call)
        except _Again as again:
            error = again.error
        await io.sleep(call.pause(error))


async def send(io: _Blocking, client: _Client, ask: _contract.Request, **options: Any) -> Any:
    """:func:`request` for one of the contract, which says how long Heaven
    may hold the answer and whether it is a change."""
    hold = ask.query.get("wait_seconds") or (ask.body or {}).get("wait_seconds") or 0
    return await request(io, client, ask.method, ask.path, query=ask.query, body=ask.body, content=ask.content, hold=hold,
                         reads=ask.idempotency == "read", usable=lambda answer: _wire.usable(ask.operation, answer), **options)


class _Call:
    """One request, however often it is sent: what goes out, what an answer
    means, and whether and when it is sent again."""

    def __init__(self, client: _Client, method: str, path: str, *, query: Optional[Mapping[str, Any]] = None,
                 body: Optional[Mapping[str, Any]] = None, content: Optional[bytes] = None,
                 idempotency_key: Optional[str] = None, hold: int = 0,
                 remaining: Optional[Callable[[], float]] = None, reconnect: float = 0, reads: bool = False,
                 repeat: Optional[str] = None, usable: Callable[[Any], bool] = lambda answer: True) -> None:
        """``hold`` is how long Heaven may hold the answer. ``remaining`` is
        what is left of a wait, and raises when nothing is. ``reconnect`` is
        how long to go on after ``max_retries``. ``reads`` says that a
        request changes nothing, as every GET does. ``repeat`` tells a person
        how to repeat a change that does not need its key. ``usable`` says
        whether an answer has what the caller needs."""
        self.method = method.upper()
        self.target = _checked_path(path)
        fields = {k: v for k, v in (query or {}).items() if v is not None}
        if client._login:
            if fields.get("project", client._login[2]) != client._login[2]:
                raise ValueError("Choose the project with hvn project use.")
            fields["project"] = client._login[2]
        if fields:
            self.target += "?" + urllib.parse.urlencode(fields)
        self.headers = {
            "Authorization": "Bearer " + client._api_key,
            "Accept": "application/json",
            "Accept-Encoding": "gzip",
            **client._about,
        }
        #: The key of a change. A read has none to send again.
        self._key: Optional[str] = None
        #: Whether an earlier try can have made the change.
        self._doubt = False
        if self.method != "GET" and not reads:
            self._key = self.headers["Idempotency-Key"] = idempotency_key or client.new_idempotency_key()
        self.data = content
        if body is not None:
            try:
                # Escapes would make a long text three times its size.
                self.data = json.dumps(body, separators=(",", ":"), ensure_ascii=False).encode()
            except UnicodeEncodeError as error:
                raise ValueError(f"The request has half of a character ({error.object[error.start]!a}) in its text, as "
                                 "os.fsdecode gives for bytes that are no text. Heaven cannot take that. Nothing was "
                                 "sent.") from None
            self.headers["Content-Type"] = "application/json"
        elif content is not None:
            self.headers["Content-Type"] = "application/octet-stream"
        self._timeout = (client._file_timeout if _carries_file(path) else client.timeout) + hold
        self._raw = self.method == "GET" and _carries_file(path)
        self._max_retries = client.max_retries
        self._remaining, self._reconnect, self._repeat, self._usable = remaining, reconnect, repeat, usable
        self._attempt = 0
        self._lost: Optional[float] = None

    def budget(self) -> float:
        """The seconds that the next try may take."""
        return min(self._timeout, self._remaining()) if self._remaining else self._timeout

    def unsure(self) -> None:
        """An answer can have been lost, so a change may have been made."""
        self._doubt = self._doubt or self._key is not None

    def lost(self, timed_out: bool, cause: BaseException) -> _Again:
        """No answer came."""
        error = self._no_answer("Heaven did not answer in time." if timed_out else "The connection to Heaven failed.")
        error.__cause__ = cause
        return _Again(error)

    def read(self, status: int, encoding: Optional[str], body: bytes) -> Any:
        """The decoded answer, or the error that it is."""
        try:
            if (encoding or "").lower() == "gzip":
                body = gzip.decompress(body)
            if self._raw and status == 200:
                return body
            decoded = json.loads(body)
        except (ValueError, OSError, EOFError):
            decoded = None
        if 200 <= status < 300 and isinstance(decoded, dict) and self._usable(decoded):
            return decoded
        problem = _contract.problem(decoded)
        if problem:
            known: Dict[str, Any] = {name: problem.get(name) for name in (
                "field", "permission", "state", "run", "limit", "missing_micros", "retry_after_seconds")}
            message = problem["message"]
            # Heaven can know of an earlier try, also one of another program.
            if self._key is not None and decoded["error"].get("outcome_unknown") is True:
                self._doubt = True
            if self._doubt:
                message += f" An earlier try got no clear answer, so the change may have been made. {self._find_out()}"
            # Heaven can have accepted a change and then answered with 503.
            self._doubt = self._doubt or status >= 500 and self._key is not None
            error = HeavenError(message, code=problem["code"], status=status, idempotency_key=self._key,
                                outcome_unknown=self._doubt, details=problem, **known)
            # This field alone says that the same request can be sent again.
            if error.retry_after_seconds is not None:
                raise _Again(error)
            raise error
        # A proxy's page, or an answer that was cut short. Cloudflare answers 520
        # to 530 of its own while it cannot reach Heaven.
        error = self._no_answer(f"HTTP {status} came back without an answer from Heaven.", status)
        if 200 <= status < 300 or status >= 500:
            raise _Again(error)
        raise error

    def pause(self, error: HeavenError) -> float:
        """The seconds until the next try, or ``error`` when there is none."""
        asked = error.retry_after_seconds or 0
        now = time.monotonic()
        self._lost = now if self._lost is None else self._lost
        if asked > _MAX_RETRY or self._attempt >= self._max_retries and now - self._lost >= self._reconnect:
            # The end of a wait explains a read that failed because of it.
            if self._remaining:
                self._remaining()
            raise error
        # Callers that were refused together must not come back together.
        delay = asked + min(0.5 * 2**min(self._attempt, 4), 5.0) * (0.5 + random.random())
        self._attempt += 1
        return min(delay, self._remaining()) if self._remaining else delay

    def _no_answer(self, why: str, status: Optional[int] = None) -> HeavenError:
        # A read changed nothing. A change may have been made before its answer
        # was lost.
        then = "Try again in a moment."
        if self._key is not None:
            self._doubt = True
            then = self._repeat or f"The change may or may not have been made. {self._find_out()}"
        return HeavenError(f"{why} {then}", code="no_answer", status=status, idempotency_key=self._key,
                           outcome_unknown=self._doubt)

    def _find_out(self) -> str:
        return self._repeat or f"Send it again with idempotency key {self._key} to find out. It is never made twice."


# Failures of a kept connection that the other end closed while it was idle.
# A timeout is not one of them.
_CLOSED = (ConnectionError, ssl.SSLEOFError, ssl.SSLZeroReturnError)


class _Connections:
    """The open connections to one origin that wait for the next request,
    the newest last. A list's ``append`` and ``pop`` are atomic, so threads
    share it without a lock that a forked child could inherit held. Nothing
    follows a redirect."""

    def __init__(self, origin: str, proxy: Optional[Tuple[str, int, Dict[str, str]]]) -> None:
        url = urllib.parse.urlsplit(origin)
        self._origin = origin
        self._tls = url.scheme == "https"
        self._host = url.hostname or ""
        self._port = url.port or (443 if self._tls else 80)
        self._proxy = proxy
        self._context: Optional[ssl.SSLContext] = None
        self._idle: List[Tuple[http.client.HTTPConnection, float]] = []
        self._pid = os.getpid()
        weakref.finalize(self, _close, self._idle)

    def __getstate__(self) -> Dict[str, Any]:
        # A copy in another process opens its own connections.
        return {"origin": self._origin, "proxy": self._proxy}

    def __setstate__(self, state: Dict[str, Any]) -> None:
        _Connections.__init__(self, state["origin"], state["proxy"])

    def close(self) -> None:
        _close(self._idle)

    def send(self, method: str, target: str, data: Optional[bytes], headers: Dict[str, str],
             timeout: float, unsure: Callable[[], None]) -> Tuple[int, http.client.HTTPMessage, bytes]:
        """Send one request and read the whole answer. ``unsure`` is called
        when it goes out again because a kept connection failed."""
        if self._proxy and not self._tls:
            target = self._origin + target
            headers = {**headers, **self._proxy[2]}
        kept = self._take()
        while True:
            conn = kept or self._open(timeout)
            if conn.sock is not None:
                conn.sock.settimeout(timeout)
            again = False
            try:
                conn.request(method, target, body=data, headers=headers)
                response = conn.getresponse()
                body = response.read()
                again = not response.will_close
                return response.status, response.headers, body
            except _CLOSED:
                # The same request goes at once on a new connection. A change
                # carries the same idempotency key, so it is never made twice.
                if kept is None:
                    raise
                kept = None
                # The other end can have closed it while it was idle, or after
                # it took the request. From here both look the same.
                unsure()
            finally:
                if again and len(self._idle) < _KEEP:
                    self._idle.append((conn, time.monotonic()))
                else:
                    conn.close()

    def _take(self) -> Optional[http.client.HTTPConnection]:
        if self._pid != os.getpid():
            # A forked child: the parent goes on with these. Closing a copy of
            # a socket leaves the parent's open, and says nothing to Heaven.
            self._pid = os.getpid()
            _close(self._idle)
        while True:
            try:
                conn, since = self._idle.pop()
            except IndexError:
                return None
            if time.monotonic() - since < _IDLE:
                return conn
            conn.close()

    def _open(self, timeout: float) -> http.client.HTTPConnection:
        host, port = (self._proxy[0], self._proxy[1]) if self._proxy else (self._host, self._port)
        if not self._tls:
            return http.client.HTTPConnection(host, port, timeout=timeout)
        if self._context is None:
            context = ssl.create_default_context()
            # urllib asks for HTTP/1.1, and a context of one's own does not.
            context.set_alpn_protocols(["http/1.1"])
            self._context = context
        conn = http.client.HTTPSConnection(host, port, timeout=timeout, context=self._context)
        if self._proxy:
            conn.set_tunnel(self._host, self._port, self._proxy[2])
        return conn


def _close(idle: List[Tuple[http.client.HTTPConnection, float]]) -> None:
    while True:
        try:
            conn, _ = idle.pop()
        except IndexError:
            return
        conn.close()


def _proxy(origin: str) -> Optional[Tuple[str, int, Dict[str, str]]]:
    """The proxy for ``origin`` as urllib chooses it: its host, port and the
    headers that sign in to it. Asked once, when the client is made."""
    url = urllib.parse.urlsplit(origin)
    if _MACOS and not urllib.request.getproxies_environment():
        # Without proxy variables urllib asks macOS, which a forked child
        # must not do.
        proxies, settings = _macos_settings()
        proxy = proxies.get(url.scheme)
        bypass = proxy and _macos_bypass(url.netloc, settings)
    else:
        proxy = urllib.request.getproxies().get(url.scheme)
        bypass = proxy and urllib.request.proxy_bypass(url.netloc)
    if not proxy or bypass:
        return None
    parsed = urllib.parse.urlsplit(proxy if "://" in proxy else "//" + proxy)
    headers = {}
    if parsed.username and parsed.password:
        who = urllib.parse.unquote(parsed.username) + ":" + urllib.parse.unquote(parsed.password)
        headers["Proxy-Authorization"] = "Basic " + base64.b64encode(who.encode()).decode("ascii")
    return (urllib.parse.unquote(parsed.hostname or ""), parsed.port or (443 if url.scheme == "https" else 80),
            headers)


# A child that fork() made after its parent asked macOS for the proxy
# settings crashes when it asks again. So a process asks only until it forks,
# and its children keep the last answer. A child without one asks a new
# process. _FORKED is only known for forks after the SDK was imported.
_MACOS = sys.platform == "darwin"
_FORKED = False
_SETTINGS: Optional[Tuple[Dict[str, str], Dict[str, Any]]] = None
_ASK = "import _scproxy, json; print(json.dumps([_scproxy._get_proxies(), _scproxy._get_proxy_settings()]))"


def _forked() -> None:
    global _FORKED
    _FORKED = True


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_forked)


def _macos_settings() -> Tuple[Dict[str, str], Dict[str, Any]]:
    """macOS's proxies by scheme, and what bypasses them."""
    global _SETTINGS
    if not _FORKED:
        _SETTINGS = _ask_here()
    elif _SETTINGS is None:
        _SETTINGS = _ask_new_process()
    return _SETTINGS


def _ask_here() -> Tuple[Dict[str, str], Dict[str, Any]]:
    import _scproxy  # type: ignore[import-not-found]

    return _scproxy._get_proxies(), _scproxy._get_proxy_settings()


def _ask_new_process() -> Tuple[Dict[str, str], Dict[str, Any]]:
    import subprocess

    # An embedded Python's executable can be the program it is part of.
    if os.path.basename(sys.executable or "").lower().startswith(("python", "pypy")):
        try:
            out = subprocess.run([sys.executable, "-I", "-S", "-c", _ASK], capture_output=True, text=True,
                                 timeout=30, check=True).stdout
            proxies, settings = json.loads(out)
            if isinstance(proxies, dict) and isinstance(settings, dict) and all(
                    isinstance(k, str) and isinstance(v, str) for k, v in proxies.items()):
                return proxies, settings
        except (OSError, ValueError, subprocess.SubprocessError):
            pass
    # Going without a proxy could fail, or reach what the proxy guards.
    raise ValueError("This process was forked, and the SDK could not read macOS's proxy settings without the risk of "
                     "a crash. Set HTTPS_PROXY, or NO_PROXY=* for none, or make the client before the fork.")


def _macos_bypass(netloc: str, settings: Dict[str, Any]) -> bool:
    bypass = getattr(urllib.request, "_proxy_bypass_macosx_sysconf", None)
    # Without urllib's own rules, the proxy is always used.
    return bool(bypass(netloc, settings)) if bypass else False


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

"""The HTTP client for Heaven sandboxes and legacy Computers.

One :class:`Heaven` holds a credential and an origin. Use ``sandboxes``
with a CLI sign-in or project key. The legacy command catalog covers Computers,
operations and command execution.

Retries follow each command's ``retry`` in the catalog (docs/API.md,
"Retries"):

- A read, or a change that takes a request ID, is sent again on a lost
  connection, a timeout or a refusal that passes (``busy``,
  ``rate_limited``, ``unavailable``, ``unknown``). A change carries the same
  ``Idempotency-Key`` every time, so a repeat answers the first attempt's
  outcome and never makes a second Computer, operation or purchase.
- Any other change, ``exec`` included, is sent again only after a refusal
  that guarantees nothing happened (``busy``, ``rate_limited``,
  ``unavailable``) or a connection that was never made. A lost answer is
  :class:`~heaven.errors.UnknownOutcomeError`: check before repeating it.
"""
from __future__ import annotations

import base64
import gzip
import http.client
import ipaddress
import json
import os
import socket
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Iterable, Iterator, List, Mapping, Optional, Sequence, Tuple, Union

from ._login import project_login
from ._version import __version__
from .errors import (
    KINDS,
    HeavenError,
    UnavailableError,
    UnknownOutcomeError,
    error_from_body,
)
from .stream import STREAM_TIMEOUT, ExecStream, open_exec_stream
from .models import (
    Accepted,
    Computer,
    ComputerDetails,
    ComputerPage,
    DeleteResult,
    ExecResult,
    Operation,
    OperationGroup,
    operation_from_view,
)

DEFAULT_DOMAIN = "heaven.dev"

#: ``exec``'s ``stdin`` in JSON is at most 1 MiB; more is sent as the body.
EXEC_JSON_STDIN_LIMIT = 1 << 20

#: The longest wait ``operation view`` takes in one request.
OPERATION_WAIT_LIMIT = 600.0

# Retry modes. IDEMPOTENT: reads, and changes sent with a request ID.
# ONCE: everything else, retried only when nothing can have happened.
IDEMPOTENT = "idempotent"
ONCE = "once"

# Kinds that say nothing changed, so any request may be sent again.
_NOTHING_CHANGED = frozenset({"busy", "rate_limited", "unavailable"})

# HTTP status to kind, for an answer that is not Heaven's JSON (a proxy's).
_STATUS_KINDS = {400: "invalid", 401: "unauthenticated", 402: "payment_required", 403: "denied", 404: "not_found", 409: "conflict", 429: "busy", 502: "unavailable", 503: "unavailable", 504: "unavailable"}


@dataclass(frozen=True)
class Response:
    """One answer: its decoded ``data``, HTTP status and headers.

    ``heaven_request_id`` is ``Heaven-Request-Id`` (quote it to support) and
    ``exit_status`` is ``Heaven-Exit-Status``, the status the command ends
    with over SSH: 1 when some targets of a change failed.
    """

    data: Any
    status: int
    headers: Mapping[str, str] = field(repr=False)
    heaven_request_id: Optional[str] = None
    exit_status: Optional[int] = None


class _NotSent(Exception):
    """The connection failed before the request could have reached Heaven."""


class _Lost(Exception):
    """The connection failed after the request may have reached Heaven, or
    the answer could not be read as Heaven's."""

    retry_after: Optional[int] = None


class Heaven:
    """A client for running commands in Heaven sandboxes. Use ``sandboxes`` with a CLI sign-in or project key.
    The Computer API is for legacy pools.

    Args:
        api_key: the bearer credential: a project key, an API key, a CLI
            sign-in's key or a signed ``heaven0`` token. Defaults to
            ``HEAVEN_API_KEY``. Without a key or an explicit address,
            sandbox requests use the project saved by ``hvn auth login``.
        domain: the deployment, as the ``heaven`` program's
            ``HEAVEN_DOMAIN``: ``heaven.dev`` by default.
        base_url: the origin to send to, overriding ``domain``. ``http://``
            is accepted only for a loopback address (tests).
        timeout: seconds to wait for each answer. Defaults to 90 seconds for
            sandbox files and 60 seconds for other requests.
        max_retries: how many more times a request may be sent (see the
            module's notes on which ones). 0 sends each request once.
        max_retry_wait: the longest ``retry_after`` to wait out; a longer
            one is raised at once.
    """

    def __init__(
        self,
        api_key: Optional[str] = None,
        *,
        domain: Optional[str] = None,
        base_url: Optional[str] = None,
        timeout: Optional[float] = None,
        max_retries: int = 2,
        max_retry_wait: float = 30.0,
    ) -> None:
        key = api_key if api_key is not None else os.environ.get("HEAVEN_API_KEY")
        self._login = None
        if key is None and base_url is None and domain is None:
            self._login = project_login()
            base_url = self._login[0]
        elif not key:
            raise ValueError("No credential: pass api_key or set HEAVEN_API_KEY.")
        if base_url is None:
            base_url = "https://" + (domain or os.environ.get("HEAVEN_DOMAIN") or DEFAULT_DOMAIN)
        self.base_url = _checked_origin(base_url)
        self.timeout = 60.0 if timeout is None else timeout
        self._file_timeout = 90.0 if timeout is None else timeout
        self.max_retries = max_retries
        self.max_retry_wait = max_retry_wait
        self._api_key = key or ""
        self._catalog: Optional[Dict[str, Dict[str, Any]]] = None
        self._sleep: Callable[[float], None] = time.sleep
        self.computers = Computers(self)
        self.operations = Operations(self)
        from .files import Files  # it reads this module's wire helpers

        from .sandboxes import Sandboxes

        self.sandboxes = Sandboxes(self)
        self.files = Files(self)

    def __repr__(self) -> str:
        return f"Heaven(base_url={self.base_url!r})"

    @staticmethod
    def new_request_id() -> str:
        """A fresh request ID. Choose one before the first attempt and pass
        it to every attempt of the same change."""
        return str(uuid.uuid4())

    # Running commands.

    def exec(
        self,
        computer: str,
        command: str,
        *,
        stdin: Optional[bytes] = None,
        timeout: Optional[float] = None,
    ) -> ExecResult:
        """Run one shell command in a Computer, as ``ssh NAME CMD`` does,
        and answer its combined output and exit status.

        The command has 30 seconds and 1 MiB of output. ``stdin`` up to
        1 MiB is sent in the JSON body; more is sent as the request body.
        A command is never repeated after it may have started: a lost
        answer raises :class:`~heaven.errors.UnknownOutcomeError`, and
        whether it ran is checked inside the Computer.
        """
        if stdin is not None and len(stdin) > EXEC_JSON_STDIN_LIMIT:
            query = {"computer": computer, "command": command}
            r = self.request(
                "POST", "/v1/computer/exec", query=query, content=bytes(stdin), retry=ONCE, timeout=timeout
            )
        else:
            body: Dict[str, Any] = {"computer": computer, "command": command}
            if stdin is not None:
                body["stdin"] = base64.b64encode(stdin).decode("ascii")
            r = self.request("POST", "/v1/computer/exec", body=body, retry=ONCE, timeout=timeout)
        return ExecResult.from_json(r.data or {})

    def exec_stream(
        self,
        computer: str,
        command: str,
        *,
        stdin: Optional[bytes] = None,
        timeout: float = STREAM_TIMEOUT,
    ) -> ExecStream:
        """Run one shell command in a Computer and answer its output as it
        is written, standard output and standard error apart, then its exit
        status, for up to the lobby's hour.

        ``timeout`` bounds the whole stream (61 minutes by default), apart
        from the client's ``timeout`` for other requests. A refusal before
        the command starts raises the usual :class:`~heaven.errors.HeavenError`
        here. Once the stream begins, one that ends without an exit status
        raises :class:`~heaven.stream.ExecStreamError` as it is read. It is
        sent once, whatever happens::

            with client.exec_stream("blog", "make test") as run:
                exit_code = run.copy_to(sys.stdout.buffer, sys.stderr.buffer)
        """
        return open_exec_stream(self, computer, command, stdin, timeout)

    def command(
        self,
        name: str,
        fields: Optional[Mapping[str, Any]] = None,
        *,
        request_id: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> Response:
        """Send any command in the catalog by its name (``"pool rename"``),
        with its fields as the reference names them (``{"pool": "web",
        "name": "www"}``), and answer the lobby's ``data``.

        A command that takes a request ID (a ``request-id`` flag in the
        catalog) is sent with ``request_id`` as its ``Idempotency-Key``, or
        with a new one, which
        the answer and any error carry. Passing ``request_id`` to a command
        that takes none raises :class:`ValueError`.
        """
        entry = self.catalog().get(name)
        if entry is None:
            raise ValueError(f"No command {name!r} in the catalog: see GET /v1/command/.")
        route = entry.get("route")
        if not route:
            raise ValueError(f"`{name}` has no HTTPS endpoint; it runs over SSH only.")
        takes_id = takes_request_id(entry)
        if request_id is not None and not takes_id:
            raise ValueError(f"`{name}` takes no request ID; see docs/API.md, Retries.")
        sent = dict(fields or {})
        if "request_id" in sent:
            raise ValueError("Pass request_id as the keyword argument, not a field.")
        if route.get("view"):
            sent["view"] = route["view"]
        if route.get("action"):
            sent["action"] = route["action"]
        method, path = route["method"], route["path"]
        mode = IDEMPOTENT if method == "GET" or takes_id else ONCE
        if method == "GET":
            return self.request(method, path, query=sent, retry=mode, timeout=timeout)
        return self.request(
            method,
            path,
            body=sent,
            request_id=(request_id or self.new_request_id()) if takes_id else None,
            retry=mode,
            timeout=timeout,
        )

    def catalog(self, *, refresh: bool = False) -> Dict[str, Dict[str, Any]]:
        """The command catalog by name and alias: each command's
        ``route``, ``fields``, ``flags`` and ``retry``. Read once from
        ``GET /v1/command/`` and kept; ``refresh`` reads it again. Every key
        may read it."""
        if self._catalog is None or refresh:
            # The full catalog: without it, the flags that say which
            # commands take a request ID are left out.
            data = self.request("GET", "/v1/command/", retry=IDEMPOTENT).data or {}
            catalog: Dict[str, Dict[str, Any]] = {}
            for entry in data.get("commands") or []:
                catalog[entry["name"]] = entry
                for alias in entry.get("aliases") or []:
                    catalog.setdefault(alias, entry)
            self._catalog = catalog
        return self._catalog

    # The wire.

    def request(
        self,
        method: str,
        path: str,
        *,
        query: Optional[Mapping[str, Any]] = None,
        body: Optional[Mapping[str, Any]] = None,
        content: Optional[bytes] = None,
        request_id: Optional[str] = None,
        retry: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> Response:
        """Send one request to this client's origin and answer its decoded
        ``data``, raising a :class:`~heaven.errors.HeavenError` for a
        refusal.

        ``path`` is an absolute path on the origin (``/v1/...``).
        ``query`` is encoded as the API reads it (a list repeats its field,
        a bool is ``true`` or ``false``); ``body`` is sent as JSON, or
        ``content`` as ``application/octet-stream``. ``request_id`` is the
        ``Idempotency-Key``.

        ``retry`` defaults to ``"idempotent"`` for a ``GET`` or a request
        sent with ``request_id``, and to ``"once"`` for any other: such a
        change is sent again only after Heaven's own refusal saying nothing
        changed, never after a lost or unreadable answer. ``"idempotent"``
        for a change without ``request_id`` raises :class:`ValueError`.
        Redirects are never followed: a ``3xx`` is raised, so the
        credential never leaves this origin.
        """
        if request_id is not None and not (1 <= len(request_id) <= 128):
            raise ValueError("A request ID is 1 to 128 characters.")
        method = method.upper()
        change = method != "GET"
        if retry is None:
            retry = IDEMPOTENT if not change or request_id is not None else ONCE
        if retry not in (IDEMPOTENT, ONCE):
            raise ValueError(f"retry is {IDEMPOTENT!r} or {ONCE!r}, not {retry!r}.")
        if retry == IDEMPOTENT and change and request_id is None:
            raise ValueError("Only a change sent with a request_id may be repeated after a lost answer.")
        if _is_sandbox_files(path) and timeout is None:
            timeout = self._file_timeout
        url = self.base_url + _checked_path(path)
        key = self._api_key
        if self._login:
            origin, key, project = self._login
            if self.base_url != origin or not _is_project_path(path) or "%" in path:
                raise ValueError("Use an API key for calls outside the signed-in project.")
            if query and "project" in query and query["project"] != project:
                raise ValueError("Choose the project with hvn project use.")
            query = {**(query or {}), "project": project}
        if query:
            url += "?" + _encode_query(query)
        if urllib.parse.urlsplit(url)[:2] != urllib.parse.urlsplit(self.base_url)[:2]:
            raise ValueError(f"{path!r} would leave {self.base_url}.")
        headers = {
            "Authorization": "Bearer " + key,
            "Accept": "application/json",
            "Accept-Encoding": "gzip",
            "User-Agent": f"heaven-python/{__version__}",
        }
        data: Optional[bytes] = None
        if body is not None:
            data = json.dumps(body, separators=(",", ":")).encode()
            headers["Content-Type"] = "application/json"
        elif content is not None:
            data = content
            headers["Content-Type"] = "application/octet-stream"
        if request_id is not None:
            headers["Idempotency-Key"] = request_id
        attempt = 0
        while True:
            try:
                return self._send(method, url, data, headers, timeout or self.timeout)
            except _NotSent as e:
                err: HeavenError = UnavailableError(f"Could not connect to {self.base_url}: {e}. Nothing was sent.")
            except _Lost as e:
                if change:
                    err = UnknownOutcomeError(_lost_message(str(e), request_id), request_id=request_id, retry_after=e.retry_after)
                else:
                    err = UnavailableError(f"{e} Nothing is changed by a read; send it again.", retry_after=e.retry_after)
            except HeavenError as e:
                err = e
            if change and err.request_id is None and request_id is not None:
                err.request_id = request_id
            if retry == IDEMPOTENT:
                retryable = err.kind in _NOTHING_CHANGED or err.kind == "unknown"
            else:
                # Only Heaven's own word that nothing changed; a proxy's
                # 429 or 503 cannot say whether the lobby acted.
                retryable = err.kind in _NOTHING_CHANGED and not getattr(err, "_not_heavens", False)
            if not retryable or attempt >= self.max_retries:
                raise err
            wait = float(err.retry_after) if err.retry_after is not None else min(0.5 * (2**attempt), 8.0)
            if wait > self.max_retry_wait:
                raise err
            self._sleep(wait)
            attempt += 1

    def _send(self, method: str, url: str, data: Optional[bytes], headers: Mapping[str, str], timeout: float) -> Response:
        req = urllib.request.Request(url, data=data, headers=dict(headers), method=method)
        try:
            with _OPENER.open(req, timeout=timeout) as resp:
                status, resp_headers, raw = resp.status, resp.headers, resp.read()
        except urllib.error.HTTPError as e:
            status, resp_headers = e.code, e.headers
            try:
                raw = e.read()
            except (OSError, http.client.HTTPException) as cut:
                raise _Lost(f"The answer was cut short: {cut!r}.") from cut
            finally:
                e.close()
        except urllib.error.URLError as e:
            if isinstance(e.reason, (ConnectionRefusedError, socket.gaierror)):
                raise _NotSent(str(e.reason)) from e
            raise _Lost(f"The connection failed: {e.reason}.") from e
        except (OSError, http.client.HTTPException) as e:  # reset, timeout, closed early
            raise _Lost(f"The connection failed: {e!r}.") from e
        return self._answer(method, url, status, resp_headers, raw)

    def _answer(self, method: str, url: str, status: int, resp_headers: Any, raw: bytes) -> Response:
        """An answer read whole, as its ``data``, or the refusal it is."""
        heaven_id = resp_headers.get("Heaven-Request-Id")
        header_wait = _retry_after_header(resp_headers.get("Retry-After"))
        where = url.split("?")[0]
        if 300 <= status < 400:
            # Never followed: a redirect would carry the credential (or a
            # change's body) somewhere this client was not pointed at.
            raise HeavenError(
                f"HTTP {status} from {where}: a redirect to {resp_headers.get('Location') or 'nowhere'!r}, not followed. "
                "Point base_url at the deployment's own origin.",
                kind="redirect",
                status=status,
                heaven_request_id=heaven_id,
            )
        try:
            if (resp_headers.get("Content-Encoding") or "").lower() == "gzip":
                raw = gzip.decompress(raw)
            path = urllib.parse.urlsplit(url).path
            if _is_sandbox_files(path) and method == "GET" and status == 200:
                envelope = {"version": 1, "data": raw}
            else:
                envelope = json.loads(raw) if raw else None
                if _is_project_path(path) and isinstance(envelope, dict):
                    if status in (200, 202):
                        envelope = {"version": 1, "data": envelope}
                    elif isinstance(envelope.get("error"), str):
                        envelope = {"error": {"kind": envelope.get("code"), "message": envelope["error"]}}
        except (ValueError, OSError, EOFError):
            envelope = None
        if isinstance(envelope, dict) and isinstance(envelope.get("error"), dict):
            err = error_from_body(envelope["error"], status=status, heaven_request_id=heaven_id)
            if err.retry_after is None:
                err.retry_after = header_wait
            raise err
        if not (200 <= status < 300) or not isinstance(envelope, dict) or envelope.get("version") != 1:
            # Not Heaven's answer: a proxy's page, or one cut short or
            # garbled. A read may be read again; a change's outcome is
            # unknown unless the status says it was refused outright.
            message = f"HTTP {status} from {where} without Heaven's answer."
            kind = _STATUS_KINDS.get(status) or ("unavailable" if method == "GET" else None)
            if method != "GET" and (kind is None or status == 429 or status >= 500):
                lost = _Lost(message)
                lost.retry_after = header_wait
                raise lost
            err = KINDS.get(kind, HeavenError)(message, kind=kind, status=status, retry_after=header_wait, heaven_request_id=heaven_id)
            err._not_heavens = True  # type: ignore[attr-defined]
            raise err
        return Response(
            data=envelope.get("data"),
            status=status,
            headers=dict(resp_headers.items()),
            heaven_request_id=heaven_id,
            exit_status=_int_or_none(resp_headers.get("Heaven-Exit-Status")),
        )


class _NoRedirects(urllib.request.HTTPRedirectHandler):
    """Answers a 3xx as it is, never following it."""

    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


# Redirects off, and no handlers beyond the defaults that send and read.
_OPENER = urllib.request.build_opener(_NoRedirects())


class Computers:
    """Computers: ``client.computers``."""

    def __init__(self, client: Heaven) -> None:
        self._client = client

    def list(
        self,
        *,
        pool: Optional[str] = None,
        tag: Optional[str] = None,
        pattern: Optional[str] = None,
        states: Optional[Sequence[str]] = None,
        shared: Optional[bool] = None,
        organization: Optional[str] = None,
        limit: Optional[int] = None,
        after: Optional[str] = None,
    ) -> ComputerPage:
        """The Computers you may see, narrowed by the filters. With
        ``limit``, one page by name; its ``next`` is the next page's
        ``after``. Without it, every match."""
        query = _without_none(
            pool=pool,
            tag=tag,
            pattern=pattern,
            states=list(states) if states else None,
            shared=shared,
            organization=organization,
            limit=limit,
            after=after,
        )
        return ComputerPage.from_json(self._client.request("GET", "/v1/computer/", query=query).data or {})

    def iter(self, *, page_size: int = 100, **filters: Any) -> Iterator[Computer]:
        """Every matching Computer, read ``page_size`` at a time."""
        after: Optional[str] = None
        while True:
            page = self.list(limit=page_size, after=after, **filters)
            yield from page.computers
            if not page.next:
                return
            after = page.next

    def get(self, computer: str, *, organization: Optional[str] = None) -> ComputerDetails:
        """One Computer by name or ID, with its latest operations."""
        query = _without_none(computer=computer, organization=organization)
        return ComputerDetails.from_json(self._client.request("GET", "/v1/computer/", query=query).data or {})

    def create(
        self,
        name: Optional[str] = None,
        *,
        pool: Optional[str] = None,
        request_id: Optional[str] = None,
        **fields: Any,
    ) -> Accepted:
        """Create one Computer and answer its accepted operation.

        ``fields`` are the rest of ``create``'s fields as the reference
        names them (``template``, ``image``, ``disk``, ``tags``,
        ``setup_script``, ``copy={"computer": ...}``, ...). Without a pool
        it uses your default pool. The change carries ``request_id`` (or a
        new one, in the answer) as its ``Idempotency-Key``, so sending it
        again after a lost answer never makes a second Computer. For
        ``count``, ``names`` or ``dry_run``, whose answers list several,
        use ``client.command("create", ...)``.
        """
        several = {"count", "names", "dry_run"} & set(fields)
        if several:
            raise ValueError(f"create() makes one Computer; send {sorted(several)} with client.command('create', ...).")
        body = dict(fields)
        body.update(_without_none(name=name, pool=pool))
        r = self._client.request(
            "POST",
            "/v1/computer/create",
            body=body,
            request_id=request_id or Heaven.new_request_id(),
        )
        return Accepted.from_json(r.data or {})

    def delete(self, *computers: str, request_id: Optional[str] = None) -> DeleteResult:
        """Delete Computers with their disks and snapshots, at once and
        without confirmation. Each Computer's result says whether it was
        accepted; a refusal of some is in their ``error``, not raised."""
        if not computers:
            raise ValueError("Name at least one Computer to delete.")
        r = self._client.request(
            "POST",
            "/v1/computer/delete",
            body={"computers": list(computers)},
            request_id=request_id or Heaven.new_request_id(),
        )
        return DeleteResult.from_json(r.data or {})


class Operations:
    """Operations: ``client.operations``."""

    def __init__(self, client: Heaven) -> None:
        self._client = client

    def get(self, operation: str) -> Union[Operation, OperationGroup]:
        """An operation or operation group as it is now."""
        r = self._client.request("GET", "/v1/operation/", query={"operation": operation})
        return operation_from_view(r.data or {})

    def wait(self, operation: Union[str, Operation, OperationGroup], timeout: float = OPERATION_WAIT_LIMIT) -> Union[Operation, OperationGroup]:
        """Wait up to ``timeout`` seconds for an operation to finish, and
        answer it as it is then. One still ``accepted`` when the time is up
        is answered as such, not raised: the work goes on, and waiting
        again picks it up."""
        op_id = operation if isinstance(operation, str) else operation.id
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining < 1:
                return self.get(op_id)
            left = min(int(remaining), int(OPERATION_WAIT_LIMIT))
            try:
                r = self._client.request(
                    "GET",
                    "/v1/operation/",
                    query={"operation": op_id, "wait": True, "timeout": f"{left}s"},
                    timeout=left + 30.0,
                    retry=ONCE,
                )
                op = operation_from_view(r.data or {})
            except UnknownOutcomeError as err:
                # An expired server wait returns unknown. The group variant
                # can omit operation_id. Read this ID without starting another wait.
                if err.status != 503 or err.body.get("kind") != "unknown" or err.operation_id not in (None, op_id):
                    raise
                op = self.get(op_id)
                if remaining <= OPERATION_WAIT_LIMIT:
                    return op
            if op.done or time.monotonic() >= deadline:
                return op


def takes_request_id(entry: Mapping[str, Any]) -> bool:
    """Whether a catalog entry's command takes a request ID, as the
    ``heaven`` program decides it: a ``request-id`` flag."""
    return any(f.get("name") == "request-id" for f in entry.get("flags") or [])


def _checked_path(path: str) -> str:
    """A path on the client's own origin: absolute, with no scheme, host,
    query, fragment or dot segment of its own."""
    if (
        not path.startswith("/")
        or path.startswith("//")
        or any(c in path for c in "?#\\@")
        or any(ord(c) <= 0x20 or ord(c) == 0x7F for c in path)
        or any(seg in (".", "..") for seg in path.split("/"))
    ):
        raise ValueError(f"{path!r} is not a path on the origin, such as /v1/computer/.")
    return path


def _is_sandbox_files(path: str) -> bool:
    """``/v1/sandboxes/ID/files``, whose GET answers raw bytes."""
    parts = path.split("/")
    return len(parts) == 5 and parts[1:3] == ["v1", "sandboxes"] and parts[4] == "files"


def _is_project_path(path: str) -> bool:
    """The project API, which answers its data and errors without the command envelope."""
    return (path in ("/v1/snapshots", "/v1/sandboxes", "/v1/project/", "/v1/project/wallet")
            or path.startswith(("/v1/snapshots/", "/v1/sandboxes/", "/v1/sandbox-tickets/")))


def _int_or_none(value: Optional[str]) -> Optional[int]:
    try:
        return int(value) if value is not None else None
    except ValueError:
        return None


def _retry_after_header(value: Optional[str]) -> Optional[int]:
    """Retry-After in seconds; an HTTP date is left to the backoff."""
    if value and value.strip().isdigit():
        return int(value.strip())
    return None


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


def _encode_query(query: Mapping[str, Any]) -> str:
    pairs: List[Tuple[str, str]] = []
    for name, value in query.items():
        values: Iterable[Any] = value if isinstance(value, (list, tuple)) else [value]
        for v in values:
            if isinstance(v, bool):
                pairs.append((name, "true" if v else "false"))
            elif isinstance(v, (str, int, float)):
                pairs.append((name, str(v)))
            else:
                raise TypeError(f"Query field {name!r} cannot be {type(v).__name__}; a GET takes strings, numbers, bools and lists of them.")
    return urllib.parse.urlencode(pairs)


def _without_none(**fields: Any) -> Dict[str, Any]:
    return {k: v for k, v in fields.items() if v is not None}


def _lost_message(reason: str, request_id: Optional[str]) -> str:
    if request_id:
        return f"{reason} The outcome is unknown: send the same request again with request_id={request_id!r}."
    return f"{reason} The outcome is unknown: check before repeating it (docs/API.md, Retries)."


"""The project's sandboxes."""
from __future__ import annotations

import asyncio
import base64
import codecs
import copy
import inspect
import math
import os
import re
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, AsyncIterator, Callable, Dict, Iterator, List, Mapping, Optional, Sequence, TypeVar, Union

from .client import RECONNECT
from .errors import HeavenError

if TYPE_CHECKING:
    from .client import Heaven

_SANDBOXES = "/v2/sandboxes"
_SNAPSHOTS = "/v2/snapshots"
_SEGMENT = re.compile(r"[A-Za-z0-9_-]{1,64}")
# States that Heaven itself is about to change.
_WAITING = frozenset({"queued", "starting", "pausing", "stopping", "deleting"})
# The longest that Heaven holds an answer until there is news, in seconds.
_MAX_HOLD = 20
_POLL = 0.25
# How long the request that starts a command may wait for its end, in seconds.
# Most commands take one request. What takes longer is read by its job ID,
# which no lost answer can repeat.
_FIRST = 1
# The least time between two reads of output that is still being written.
_OUTPUT = 0.1
_WAIT = 300.0
_T = TypeVar("_T", "Sandbox", "SandboxJob")


def _segment(value: str, what: str) -> str:
    """One part of a path. A value that could change the address is refused
    before anything is sent."""
    if not isinstance(value, str) or not _SEGMENT.fullmatch(value):
        raise ValueError(f"The {what} {value!r} is not 1 to 64 letters, digits, dashes or underscores. Nothing was sent.")
    return value


@dataclass(frozen=True)
class SandboxReason:
    """Why something is in a state that you did not ask for. Branch on
    ``code`` and show ``message``."""

    code: str
    message: str


def _reason(status: Mapping[str, Any]) -> Optional[SandboxReason]:
    reason = status.get("reason")
    return SandboxReason(reason["code"], reason["message"]) if reason else None


class SandboxTimeout(TimeoutError):
    """The wait ended first. Heaven carries on, so you can call
    ``handle.wait()`` again. ``handle`` is the sandbox or command as it was
    last seen."""

    def __init__(self, handle: Union[Sandbox, SandboxJob], message: Optional[str] = None):
        self.handle = handle
        message = message or ("The wait ended before the work did. The work carries on. "
                              "Call wait() on this error's handle to go on waiting.")
        # A start that waits for room, for example, says so.
        super().__init__(f"{message} Last reported: {handle.reason.message}" if handle.reason else message)


class SandboxFailed(HeavenError):
    """A change or a command ended without its result. ``handle`` is the
    sandbox or command as it ended."""

    def __init__(self, handle: Union[Sandbox, SandboxJob], message: str):
        if isinstance(handle, SandboxJob):
            super().__init__(message, code="job_failed", state=handle.state, job=handle.id)
        else:
            super().__init__(message, code="sandbox_failed", state=handle.state, run=handle.run)
        self.handle = handle


class _Wait:
    """The end of a wait, and when its last request began."""

    def __init__(self, timeout: Optional[float]):
        self.end = math.inf if timeout is None else time.monotonic() + timeout
        self.last = -math.inf
        self.handle: Any = None

    def remaining(self) -> float:
        left = self.end - time.monotonic()
        if left <= 0:
            raise SandboxTimeout(self.handle)
        return left

    def hold(self) -> int:
        """Whole seconds for Heaven to hold an answer that must arrive a
        second before the wait ends."""
        return max(0, int(min(_MAX_HOLD, self.end - time.monotonic() - 1)))

    def first(self, holds: bool, longest: int = _MAX_HOLD) -> int:
        """How long to hold the answer to the request that starts the work."""
        self.last = time.monotonic()
        return min(longest, self.hold()) if holds else 0

    def pause(self) -> float:
        """How long to wait before the next read. One that Heaven holds goes
        at once, but no sooner than a poll after the request before it."""
        left = self.remaining()
        pause = _POLL - (time.monotonic() - self.last) if self.hold() else _POLL
        return max(0.0, min(pause, left))

    def read(self) -> Any:
        self.last = time.monotonic()
        self.handle = self.handle._read(self.hold(), self.remaining)
        return self.handle


def _wait(current: _T, limit: _Wait) -> _T:
    limit.handle = current
    while current._waiting:
        time.sleep(limit.pause())
        current = limit.read()
    return current


async def _wait_async(current: _T, limit: _Wait) -> _T:
    limit.handle = current
    while current._waiting:
        await asyncio.sleep(limit.pause())
        current = await asyncio.to_thread(limit.read)
    return current


def _abandon(box: Sandbox, key: Optional[str], error: BaseException) -> BaseException:
    """Delete a new sandbox that nobody got, and return what to raise.
    Otherwise it could go on or start later, and cost money unnoticed."""
    # A request that repeats an earlier key can answer a sandbox with work in it.
    unused = key is None or box._waiting
    if not unused or isinstance(error, SandboxFailed) and error.state in ("deleted", "failed"):
        return error
    try:
        box.delete(wait=False)
    except Exception as cause:
        failed = HeavenError(f"Sandbox {box.id} did not start, and deleting it failed. It can still start and cost "
                             "money, so delete it by that ID.", code="cleanup_failed", run=box.run)
        failed.__cause__ = cause
        return failed
    if isinstance(error, SandboxTimeout):
        return SandboxTimeout(error.handle, "The sandbox did not start in time, so it was deleted. "
                              "Set a longer timeout, or use wait=False to keep it in the queue.")
    return error


def _started(box: Sandbox, key: Optional[str], timeout: Optional[float]) -> Sandbox:
    try:
        return _wait(box, _Wait(timeout))._check()
    except BaseException as error:
        raised = _abandon(box, key, error)
        if raised is error:
            raise
        raise raised from (raised.__cause__ or error)


async def _started_async(accept: Callable[[], Sandbox], key: Optional[str], wait: bool, timeout: Optional[float]) -> Sandbox:
    sending = asyncio.ensure_future(asyncio.to_thread(accept))
    try:
        await asyncio.shield(sending)
        return (await _wait_async(sending.result(), _Wait(timeout)))._check() if wait else sending.result()
    except BaseException as error:
        try:
            # A request that is on its way can still make a sandbox.
            box = await asyncio.wait_for(sending, 10)
        except Exception:
            raise error
        raised = await asyncio.to_thread(_abandon, box, key, error)
        if raised is error:
            raise
        raise raised from (raised.__cause__ or error)


class Sandboxes:
    """The sandboxes of the project that the key belongs to. Use
    ``client.sandboxes``."""

    def __init__(self, client: Heaven):
        self._client = client

    def _get(self, path: str, /, *, run: Optional[str] = None, job: Optional[str] = None, hold: int = 0,
             remaining: Optional[Callable[[], float]] = None, **query: Any) -> Any:
        # Part of a wait that has begun, so it outlasts a lost connection.
        reconnect = RECONNECT if remaining else 0
        try:
            return self._client._request("GET", path, query={**query, "wait_seconds": hold or None}, hold=hold,
                                         remaining=remaining, reconnect=reconnect)
        except HeavenError as error:
            # Name what the read was about.
            error.run, error.job = run or error.run, job or error.job
            raise

    def _post(self, path: str, idempotency_key: Optional[str], **fields: Any) -> Dict[str, Any]:
        return self._client.request("POST", path, body={k: v for k, v in fields.items() if v is not None},
                                    idempotency_key=idempotency_key)

    def _accept(self, options: Dict[str, Any]) -> Sandbox:
        labels = options.get("labels")
        return Sandbox(self, self._post(_SANDBOXES, options.pop("idempotency_key"),
                                        **{**options, "labels": dict(labels) if labels is not None else None}), "running")

    def create(self, name: Optional[str] = None, *, size: Optional[str] = None, nested: Optional[bool] = None,
               stop_after_seconds: Optional[int] = None, idle_timeout_seconds: Optional[int] = None,
               labels: Optional[Mapping[str, str]] = None, budget_micros: Optional[int] = None,
               outbound: Optional[str] = None, snapshot: Optional[str] = None, template: Optional[str] = None,
               template_digest: Optional[str] = None, wait: bool = True, timeout: Optional[float] = _WAIT,
               idempotency_key: Optional[str] = None) -> Sandbox:
        """Create a sandbox and wait until it runs. If it does not start
        within ``timeout`` seconds, it is deleted and this raises. In a
        ``with`` block it is also deleted at the end.

        Set ``wait=False`` to get the sandbox as soon as Heaven has accepted
        it, and to delete it yourself.

        ``size`` is ``small``, ``medium`` or ``large``. ``nested`` lets it run
        virtual machines. ``idle_timeout_seconds`` is how long it may go
        unused before it is paused, and 0 is never. Without it the project's
        setting counts, which is never unless someone changed it.
        ``stop_after_seconds`` sets an end time, when it stops and keeps its
        files. It has none unless you set one. ``labels`` are names and
        values to find it by. ``budget_micros`` is the most that all its runs
        may cost together, in millionths of a US dollar. ``outbound`` is
        ``off``, ``integrations`` or the only hosts it may reach, such as
        ``domains:github.com,*.example.org``. A ``snapshot`` keeps its own
        size, mode and outbound limits.
        """
        box = self._accept(dict(name=name, size=size, nested=nested, stop_after_seconds=stop_after_seconds,
                                idle_timeout_seconds=idle_timeout_seconds, labels=labels, budget_micros=budget_micros,
                                outbound=outbound, snapshot=snapshot, template=template,
                                template_digest=template_digest, idempotency_key=idempotency_key))
        return _started(box, idempotency_key, timeout) if wait else box

    async def create_async(self, name: Optional[str] = None, *, wait: bool = True, timeout: Optional[float] = _WAIT,
                           **options: Any) -> Sandbox:
        """:meth:`create` without blocking the event loop. It takes the same
        options."""
        return await _started_async(lambda: self.create(name, wait=False, **options), options.get("idempotency_key"), wait, timeout)

    def run_batch(self, commands: Sequence[str], *, max_concurrency: int, timeout: Optional[float] = None,
                  **options: Any) -> List[SandboxJob]:
        """Run each command in its own sandbox and return the results in the
        same order. It takes the options of :meth:`create`.

        A command that exits with an error is a result. Any other error
        starts no more sandboxes and is raised once the running ones are
        deleted. ``timeout`` applies to each command, and to each start
        instead of the usual 5 minutes.
        """
        if type(max_concurrency) is not int or max_concurrency < 1:
            raise ValueError("max_concurrency must be a whole number from 1 up.")
        if isinstance(commands, (str, bytes)) or any(not isinstance(c, str) or not c.strip() for c in commands):
            raise ValueError("Pass a list of commands, none of them empty.")
        items = tuple(commands)
        if not items:
            return []
        pending = iter(enumerate(items))
        lock = threading.Lock()
        stopped = threading.Event()
        results: Dict[int, SandboxJob] = {}

        def worker() -> None:
            while not stopped.is_set():
                with lock:
                    index, command = next(pending, (None, ""))
                if index is None:
                    return
                try:
                    with self.create(timeout=_WAIT if timeout is None else timeout, **options) as box:
                        results[index] = box.exec(command, timeout=timeout)
                except BaseException:
                    stopped.set()
                    raise

        with ThreadPoolExecutor(max_workers=min(max_concurrency, len(items))) as pool:
            for task in [pool.submit(worker) for _ in range(min(max_concurrency, len(items)))]:
                task.result()
        return [results[i] for i in range(len(items))]

    def get(self, sandbox: str) -> Sandbox:
        """Read a sandbox by its ID or name."""
        return Sandbox(self, self._get(f"{_SANDBOXES}/{_segment(sandbox, 'sandbox')}"))

    def get_run(self, run: str) -> Sandbox:
        """Read one run of a sandbox, such as one that you started before
        your program restarted."""
        return Sandbox(self, self._get(f"/v2/runs/{_segment(run, 'run')}", run=run))

    def list(self, *, state: Union[str, Sequence[str], None] = None,
             labels: Optional[Mapping[str, str]] = None) -> List[Sandbox]:
        """Read the project's sandboxes, newest first. Choose one or more
        states, or labels that all have to match. Deleted sandboxes are only
        listed when you ask for that state."""
        states = state if isinstance(state, str) or state is None else ",".join(state)
        label = ",".join(f"{name}:{value}" for name, value in (labels or {}).items())
        boxes: List[Sandbox] = []
        cursor = None
        while True:
            page = self._get(_SANDBOXES, state=states, label=label or None, limit=200, cursor=cursor)
            boxes += [Sandbox(self, status) for status in page["sandboxes"]]
            cursor = page["next_cursor"]
            if not cursor:
                return boxes

    def project(self) -> Dict[str, Any]:
        """Read the project and what this key may do in it (``actions``)."""
        return self._get("/v2/project")

    def wallet(self) -> Dict[str, Optional[int]]:
        """Read the project's credit, in millionths of a US dollar.
        ``cap_micros`` is ``None`` without a spending cap."""
        return self._get("/v2/project/wallet")

    def snapshots(self) -> List[Dict[str, Any]]:
        """List the project's snapshots."""
        return self._get(_SNAPSHOTS)["snapshots"]

    def delete_snapshot(self, name: str, *, idempotency_key: Optional[str] = None) -> Dict[str, Any]:
        """Delete a snapshot. Sandboxes that started from it keep their
        disks. Its name cannot be used again."""
        return self._client.request("DELETE", f"{_SNAPSHOTS}/{_segment(name, 'snapshot')}", idempotency_key=idempotency_key)


class Sandbox:
    """A sandbox as it was when it was read. Every change returns a new one.
    Use it in a ``with`` block to delete it at the end.

    Attributes:
        id: the ID, which never changes. A deleted sandbox's name can be
            used again.
        name: its name.
        state: ``queued``, ``starting``, ``running``, ``pausing``,
            ``stopping``, ``deleting``, ``paused``, ``stopped``, ``deleted``
            or ``failed``.
        reason: why it is in this state, if you did not ask for that.
        run: the current or last run. Each create, start, resume or fork
            begins a new one.
        labels: its labels.
        created_at: an RFC 3339 time.
        status: the whole answer of the API as a dict, with the price, the
            times and the size.
    """

    def __init__(self, api: Sandboxes, status: Dict[str, Any], goal: Optional[str] = None):
        self._api = api
        self._goal = goal
        self.status = status
        self.id: str = status["sandbox"]
        self.name: str = status["name"]
        self.state: str = status["state"]
        self.reason = _reason(status)
        self.run: Optional[str] = status["run"]
        self.labels: Dict[str, str] = status["labels"]
        self.created_at: str = status["created_at"]

    def __repr__(self) -> str:
        return f"Sandbox(id={self.id!r}, name={self.name!r}, state={self.state!r})"

    @property
    def _waiting(self) -> bool:
        return self.state in _WAITING

    def _path(self, *rest: str) -> str:
        return "/".join((_SANDBOXES, _segment(self.id, "sandbox")) + rest)

    def _read(self, hold: int, remaining: Callable[[], float]) -> Sandbox:
        path = f"/v2/runs/{_segment(self.run or '', 'run')}"
        return Sandbox(self._api, self._api._get(path, run=self.run, hold=hold, remaining=remaining), self._goal)

    def _check(self) -> Sandbox:
        # A sandbox that never started left nothing to delete.
        if self._goal in (None, self.state) or self._goal == "deleted" and self.state == "failed":
            return self
        why = f" {self.reason.message}" if self.reason else ""
        raise SandboxFailed(self, f"Sandbox {self.id} is {self.state}, not {self._goal}.{why}")

    def wait(self, timeout: Optional[float] = _WAIT) -> Sandbox:
        """Wait until the change that returned this sandbox is done. Raises
        :class:`SandboxFailed` if it ended in another way, and
        :class:`SandboxTimeout` after ``timeout`` seconds. Neither stops the
        work."""
        return _wait(self, _Wait(timeout))._check()

    async def wait_async(self, timeout: Optional[float] = _WAIT) -> Sandbox:
        """:meth:`wait` without blocking the event loop."""
        return (await _wait_async(self, _Wait(timeout)))._check()

    def _change(self, action: str, goal: str, wait: bool, timeout: Optional[float],
                idempotency_key: Optional[str], **fields: Any) -> Sandbox:
        box = Sandbox(self._api, self._api._post(self._path(action), idempotency_key, **fields), goal)
        return box.wait(timeout) if wait else box

    def start(self, *, discard_memory: Optional[bool] = None, idle_timeout_seconds: Optional[int] = None,
              stop_after_seconds: Optional[int] = None, wait: bool = True, timeout: Optional[float] = _WAIT,
              idempotency_key: Optional[str] = None) -> Sandbox:
        """Start a stopped sandbox from its files. A paused one is refused
        with ``memory_saved`` unless you set ``discard_memory=True``, because
        its saved programs would be lost."""
        return self._change("start", "running", wait, timeout, idempotency_key, discard_memory=discard_memory,
                            idle_timeout_seconds=idle_timeout_seconds, stop_after_seconds=stop_after_seconds)

    def stop(self, *, wait: bool = True, timeout: Optional[float] = _WAIT, idempotency_key: Optional[str] = None) -> Sandbox:
        """Stop the sandbox and keep its files. Its programs end, and so
        does the charge."""
        return self._change("stop", "stopped", wait, timeout, idempotency_key)

    def pause(self, *, wait: bool = True, timeout: Optional[float] = _WAIT, idempotency_key: Optional[str] = None) -> Sandbox:
        """Keep the sandbox's memory, programs and files, and end the
        charge. A nested sandbox can only stop."""
        return self._change("pause", "paused", wait, timeout, idempotency_key)

    def resume(self, *, idle_timeout_seconds: Optional[int] = None, stop_after_seconds: Optional[int] = None,
               wait: bool = True, timeout: Optional[float] = _WAIT, idempotency_key: Optional[str] = None) -> Sandbox:
        """Continue a paused sandbox where it left off."""
        return self._change("resume", "running", wait, timeout, idempotency_key,
                            idle_timeout_seconds=idle_timeout_seconds, stop_after_seconds=stop_after_seconds)

    def update(self, *, idle_timeout_seconds: Optional[int] = None, stop_after_seconds: Optional[int] = None,
               idempotency_key: Optional[str] = None) -> Sandbox:
        """Change when this sandbox pauses or stops by itself, at any time.
        What you leave out stays as it is.

        ``idle_timeout_seconds`` pauses it after this long without use. A
        running command, typing and an open connection are use. 0 means
        never. It stays with the sandbox. ``stop_after_seconds`` stops it
        this long after it started to run and keeps its files. 0 removes the
        end time. It holds for one run."""
        fields = {"idle_timeout_seconds": idle_timeout_seconds, "stop_after_seconds": stop_after_seconds}
        return Sandbox(self._api, self._api._client.request(
            "PATCH", self._path(), body={k: v for k, v in fields.items() if v is not None}, idempotency_key=idempotency_key))

    def fork(self, name: Optional[str] = None, *, idle_timeout_seconds: Optional[int] = None,
             stop_after_seconds: Optional[int] = None, wait: bool = True, timeout: Optional[float] = _WAIT,
             idempotency_key: Optional[str] = None) -> Sandbox:
        """Start a new sandbox from the files of this stopped one, including
        any credentials on its disk. Like ``create``, it leaves nothing
        behind when it fails."""
        box = self._change("fork", "running", False, None, idempotency_key, name=name,
                           idle_timeout_seconds=idle_timeout_seconds, stop_after_seconds=stop_after_seconds,
                           source_run=self.run)
        return _started(box, idempotency_key, timeout) if wait else box

    def cancel(self, *, idempotency_key: Optional[str] = None) -> Sandbox:
        """Cancel this start while it is queued. A sandbox with a save keeps
        it."""
        path = f"/v2/runs/{_segment(self.run or '', 'run')}/cancel"
        return Sandbox(self._api, self._api._post(path, idempotency_key))

    def delete(self, *, wait: bool = True, timeout: Optional[float] = _WAIT, idempotency_key: Optional[str] = None) -> Sandbox:
        """Delete the sandbox with its files, memory and command output.
        This cannot be undone."""
        limit = _Wait(timeout)
        hold = limit.first(wait)
        status = self._api._client._request("DELETE", self._path(), query={"wait_seconds": hold or None}, hold=hold,
                                            idempotency_key=idempotency_key)
        box = Sandbox(self._api, status, "deleted")
        return _wait(box, limit)._check() if wait else box

    def __enter__(self) -> Sandbox:
        return self

    def __exit__(self, *exc: Any) -> None:
        self.delete()

    async def __aenter__(self) -> Sandbox:
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await asyncio.to_thread(self.delete)

    def snapshot(self, name: str, *, timeout: float = _WAIT, idempotency_key: Optional[str] = None) -> Dict[str, Any]:
        """Give the disk of this stopped or paused sandbox a name, to start
        new sandboxes from. It includes any credentials on the disk. This
        waits for the save to be copied, for up to ``timeout`` seconds."""
        wait = _Wait(timeout)
        source = _wait(self, wait)._check()
        key = idempotency_key or self._api._client.new_idempotency_key()
        while True:
            try:
                return self._api._client._request("POST", self._path("snapshots"), remaining=wait.remaining,
                                                  body={"snapshot": name, "source_run": source.run}, idempotency_key=key)
            except HeavenError as error:
                if error.code != "snapshot_uploading":
                    raise
                time.sleep(min(error.retry_after_seconds or 1, wait.remaining()))

    def _exec(self, command: str, idempotency_key: Optional[str], hold: int, cwd: Optional[str],
              env: Optional[Mapping[str, str]], stdin: Union[str, bytes, None]) -> SandboxJob:
        key = _segment(idempotency_key or self._api._client.new_idempotency_key(), "idempotency key")
        body: Dict[str, Any] = {"command": command}
        if cwd is not None:
            body["cwd"] = cwd
        if env is not None:
            body["env"] = dict(env)
        if isinstance(stdin, str):
            body["stdin"] = stdin
        elif stdin is not None:
            body["stdin"], body["encoding"] = base64.b64encode(stdin).decode("ascii"), "base64"
        if hold:
            body["wait_seconds"] = hold
        return SandboxJob(self, self._api._client._request("POST", self._path("exec"), body=body, hold=hold, idempotency_key=key))

    def exec(self, command: str, *, cwd: Optional[str] = None, env: Optional[Mapping[str, str]] = None,
             stdin: Union[str, bytes, None] = None, on_stdout: Optional[Callable[[str], Any]] = None,
             on_stderr: Optional[Callable[[str], Any]] = None, wait: bool = True, timeout: Optional[float] = None,
             idempotency_key: Optional[str] = None) -> SandboxJob:
        """Run a bash command as root and wait until it ends. Its exit code
        is in the result, whatever it is::

            job = box.exec("pytest", cwd="/work/app", env={"CI": "1"}, on_stdout=sys.stdout.write)

        ``cwd`` is the folder to run in, ``/work`` unless you set it. ``env``
        adds environment variables. ``stdin`` is what the command reads from
        its standard input, up to 1 MiB. ``on_stdout`` and ``on_stderr`` get
        the output as the command writes it. The result has all of it as
        well.

        The command has no time limit. ``timeout`` only ends the wait, and
        ``cancel`` on the job ends the command. A lost connection does not
        stop it or run it twice. Set ``wait=False`` to get the job as soon as
        the command has started."""
        live = _live(on_stdout, on_stderr, wait)
        limit = _Wait(timeout)
        job = self._exec(command, idempotency_key, limit.first(wait and not live, _FIRST), cwd, env, stdin)
        if not wait:
            return job
        return _collect(job, limit, on_stdout, on_stderr)._check() if live else _finish(job, limit)

    async def exec_async(self, command: str, *, cwd: Optional[str] = None, env: Optional[Mapping[str, str]] = None,
                         stdin: Union[str, bytes, None] = None, on_stdout: Optional[Callable[[str], Any]] = None,
                         on_stderr: Optional[Callable[[str], Any]] = None, wait: bool = True,
                         timeout: Optional[float] = None, idempotency_key: Optional[str] = None) -> SandboxJob:
        """:meth:`exec` without blocking the event loop. ``on_stdout`` and
        ``on_stderr`` can be coroutine functions."""
        live = _live(on_stdout, on_stderr, wait)
        limit = _Wait(timeout)
        job = await asyncio.to_thread(self._exec, command, idempotency_key, limit.first(wait and not live, _FIRST), cwd, env, stdin)
        if not wait:
            return job
        if live:
            return (await _collect_async(job, limit, on_stdout, on_stderr))._check()
        return await _finish_async(job, limit)

    def result(self, job: str) -> SandboxJob:
        """Read a command by its job ID. This never runs it again."""
        return SandboxJob(self, self._api._get(self._path("jobs", _segment(job, "job")), job=job))

    def logs(self, job: str, after: Optional[str] = None) -> SandboxJob:
        """Read only what a command printed after ``after``, which is the
        ``next`` of an earlier read. One read can have less than everything,
        also after the command has ended. ``stream`` on the job reads it
        all."""
        return SandboxJob(self, self._api._get(self._path("jobs", _segment(job, "job"), "logs"), job=job, after=after))

    def upload(self, local: Union[str, os.PathLike[str]], remote: str) -> SandboxCopy:
        """Copy a file or a whole folder into the sandbox, of any size.

        ``remote`` is its new path, and a relative one starts in ``/work``.
        Links and permissions are kept. Files of the same name are replaced
        and others stay. Nothing changes until all of it has arrived."""
        from . import _folder

        return SandboxCopy(*_folder.upload(self._api._client, self._path("transfer"), os.fspath(local), remote))

    def download(self, remote: str, local: Union[str, os.PathLike[str]]) -> SandboxCopy:
        """Copy a file or a whole folder out of the sandbox, of any size.

        ``local`` is its new path. Links and permissions are kept, and
        nothing is ever written outside ``local``. Files of the same name are
        replaced and others stay. Nothing changes until all of it has
        arrived."""
        from . import _folder

        return SandboxCopy(*_folder.download(self._api._client, self._path("transfer"), remote, os.fspath(local)))

    def read_file(self, path: str) -> bytes:
        """Read a file of up to 1 MiB."""
        return self._api._get(self._path("files"), path=path)

    def write_file(self, path: str, data: Union[str, bytes], *, idempotency_key: Optional[str] = None) -> int:
        """Write a file of up to 1 MiB and return its size in bytes. Its
        folder must exist."""
        content = data.encode() if isinstance(data, str) else data
        return self._api._client.request("POST", self._path("files"), query={"path": path}, content=content,
                                         idempotency_key=idempotency_key)["bytes"]

    def transfer(self, step: Dict[str, Any], *, run: Optional[str] = None, data: Optional[bytes] = None) -> Dict[str, Any]:
        """Send one step of a transfer yourself. :meth:`upload` and
        :meth:`download` do all of them for you. Pass the ``run`` that the
        start step returned to every later step. A chunk has up to 512 KiB.
        Commit with the SHA-256 digest of the whole file."""
        if data is not None and len(data) > 512 * 1024:
            raise ValueError("A chunk has up to 512 KiB.")
        chunk = base64.b64encode(data).decode("ascii") if data is not None else None
        result = self._api._post(self._path("transfer"), None, transfer=step, run=run, data=chunk)
        if "data" in result:
            result["data"] = base64.b64decode(result["data"], validate=True)
        return result

    def storage(self) -> Dict[str, Any]:
        """Read the size and time of the sandbox's save."""
        return self._api._get(self._path("storage"))

    def preview(self, port: int, *, visibility: str = "private", expires_in_seconds: Optional[int] = None,
                idempotency_key: Optional[str] = None) -> Dict[str, Any]:
        """Get a web address for a port. The app must listen on 0.0.0.0.

        ``url`` in the answer is for a browser. Only people in the project
        can open it unless you choose ``link`` or ``public``. ``origin`` is
        the app's own address. A program opens it with the headers from
        ``client.preview_headers()``."""
        return _with_origin(self._api._post(self._path("previews"), idempotency_key, port=port, visibility=visibility,
                                            expires_in_seconds=expires_in_seconds))

    def previews(self) -> List[Dict[str, Any]]:
        """List the sandbox's web previews."""
        return [_with_origin(preview) for preview in self._api._get(self._path("previews"))["previews"]]

    def withdraw(self, name: str, revision: int, *, idempotency_key: Optional[str] = None) -> bool:
        """Close a web preview, if ``revision`` is still its current one."""
        return self._api._post(self._path("previews", "withdraw"), idempotency_key, name=name, revision=revision)["withdrawn"]


def _with_origin(preview: Dict[str, Any]) -> Dict[str, Any]:
    """Add the app's own address if the answer lacks it. A private preview's
    ``url`` is the page that signs people in first."""
    if preview.get("origin"):
        return preview
    url = urllib.parse.urlsplit(preview.get("url") or "")
    hosts = urllib.parse.parse_qs(url.query).get("host", []) if preview.get("visibility") == "private" else [url.netloc]
    return {**preview, "origin": "https://" + hosts[0]} if hosts and hosts[0] else preview


@dataclass(frozen=True)
class SandboxCopy:
    """What ``upload`` or ``download`` copied."""

    #: The number of files and links.
    files: int
    #: Sockets, pipes and devices, which cannot be copied.
    skipped: List[str]
    #: Files that a program wrote to during the copy. Check them.
    changed: List[str]


class SandboxJob:
    """A command as it was when it was read.

    Attributes:
        id: the job ID.
        state: ``running``, ``finished``, ``cancelled`` (also when the
            sandbox was stopped) or ``unknown``, which means that Heaven lost
            the result. It never runs the command again.
        reason: why the command ended, if the exit code does not say. Its
            ``code`` is ``out_of_memory``, ``sandbox_stopped`` or
            ``result_lost``.
        exit_code: set once the command has ended.
        stdout, stderr: what it printed. Bytes that are not text are replaced.
        stdout_raw, stderr_raw: the same output, byte for byte.
        truncated: some of the output is missing. Heaven keeps the first 2 MiB
            and the last 6 MiB of a command.
        next: pass it to ``logs`` or ``stream`` to read only what comes after.
    """

    def __init__(self, box: Sandbox, status: Dict[str, Any], text: Optional[Sequence[Any]] = None):
        self.sandbox = box
        self.id: str = status["job"]
        self.state: str = status["state"]
        self.reason = _reason(status)
        self.exit_code: Optional[int] = status["exit_code"]
        binary = status["encoding"] == "base64"
        self.stdout_raw: bytes = base64.b64decode(status["stdout"]) if binary else status["stdout"].encode()
        self.stderr_raw: bytes = base64.b64decode(status["stderr"]) if binary else status["stderr"].encode()
        self.truncated: bool = status["truncated"]
        self.next: str = status["next"]
        self._text: Optional[List[str]] = None
        if text:
            # A read can end in the middle of a character. The decoders keep it.
            self._text = [decoder.decode(raw) for decoder, raw in zip(text, (self.stdout_raw, self.stderr_raw))]

    def __repr__(self) -> str:
        return f"SandboxJob(id={self.id!r}, state={self.state!r}, exit_code={self.exit_code!r})"

    @property
    def stdout(self) -> str:
        return self._text[0] if self._text else self.stdout_raw.decode("utf-8", errors="replace")

    @property
    def stderr(self) -> str:
        return self._text[1] if self._text else self.stderr_raw.decode("utf-8", errors="replace")

    @property
    def _waiting(self) -> bool:
        return self.state == "running"

    @property
    def _size(self) -> int:
        return len(self.stdout_raw) + len(self.stderr_raw)

    def _path(self, *rest: str) -> str:
        return self.sandbox._path("jobs", _segment(self.id, "job"), *rest)

    def _read(self, hold: int, remaining: Callable[[], float]) -> SandboxJob:
        return SandboxJob(self.sandbox, self.sandbox._api._get(self._path(), job=self.id, hold=hold, remaining=remaining))

    def _check(self) -> SandboxJob:
        if self.exit_code is None:
            why = self.reason.message if self.reason else f"Its state is {self.state}."
            raise SandboxFailed(self, f"Command {self.id} has no exit code. {why}")
        return self

    def wait(self, timeout: Optional[float] = None) -> SandboxJob:
        """Wait until the command ends. There is no time limit unless you set
        ``timeout``, in seconds. Ending the wait leaves the command running."""
        return _finish(self, _Wait(timeout))

    async def wait_async(self, timeout: Optional[float] = None) -> SandboxJob:
        """:meth:`wait` without blocking the event loop."""
        return await _finish_async(self, _Wait(timeout))

    def stream(self, after: Optional[str] = None) -> Iterator[SandboxJob]:
        """Follow the output as the command writes it, until it ends. Each
        item holds only what is new::

            job = box.exec("pytest", wait=False)
            for chunk in job.stream():
                print(chunk.stdout + chunk.stderr, end="")
            print(job.wait().exit_code)

        After a lost connection it goes on where it was. Pass the ``next`` of
        an earlier read to go on from there."""
        for chunk in _follow(self, after, _Wait(None)):
            if chunk._size:
                yield chunk

    async def stream_async(self, after: Optional[str] = None) -> AsyncIterator[SandboxJob]:
        """:meth:`stream` without blocking the event loop."""
        async for chunk in _follow_async(self, after, _Wait(None)):
            if chunk._size:
                yield chunk

    def cancel(self, *, force: bool = False, wait: bool = True, timeout: Optional[float] = _WAIT) -> SandboxJob:
        """End the command and everything it started, and wait until it has
        ended. What is left after 10 seconds is killed, or at once with
        ``force=True``. A command that had already ended keeps its result."""
        limit = _Wait(timeout)
        hold = limit.first(wait)
        body = {"force": force, **({"wait_seconds": hold} if hold else {})}
        job = SandboxJob(self.sandbox, self.sandbox._api._client._request("POST", self._path("cancel"), body=body, hold=hold))
        return _wait(job, limit) if wait else job


class _Follow:
    """Reads a command's output after one point, until it has ended and
    nothing is left. A lost answer is asked for again from the same place."""

    def __init__(self, job: SandboxJob, after: Optional[str], limit: _Wait):
        self.job, self.after, self.limit = job, after, limit
        limit.handle = job
        # What is left to read is only known for a read from the start.
        self.seen: float = 0 if after is None else math.nan
        self.text = [codecs.getincrementaldecoder("utf-8")("replace") for _ in range(2)]
        self.gap = 0.0
        self.done = False

    def read(self) -> SandboxJob:
        self.limit.remaining()
        self.limit.last = time.monotonic()
        status = self.job.sandbox._api._get(self.job._path("logs"), job=self.job.id, hold=self.limit.hold(),
                                            remaining=self.limit.remaining, after=self.after)
        chunk = SandboxJob(self.job.sandbox, status, self.text)
        size, ended = chunk._size, not chunk._waiting
        self.after = chunk.next
        self.seen += size
        self.done = ended and (not size or self.seen == status["stdout_bytes"] + status["stderr_bytes"])
        # Output often comes in many small pieces. An answer without any was
        # not held.
        self.gap = 0.0 if ended or size > 64 * 1024 else _OUTPUT if size else _POLL
        return chunk

    def pause(self) -> float:
        return max(0.0, min(self.gap - (time.monotonic() - self.limit.last), self.limit.remaining()))


def _follow(job: SandboxJob, after: Optional[str], limit: _Wait) -> Iterator[SandboxJob]:
    reader = _Follow(job, after, limit)
    while True:
        yield reader.read()
        if reader.done:
            return
        time.sleep(reader.pause())


async def _follow_async(job: SandboxJob, after: Optional[str], limit: _Wait) -> AsyncIterator[SandboxJob]:
    reader = _Follow(job, after, limit)
    while True:
        yield await asyncio.to_thread(reader.read)
        if reader.done:
            return
        await asyncio.sleep(reader.pause())


def _joined(chunks: List[SandboxJob]) -> SandboxJob:
    job = copy.copy(chunks[-1])
    job.stdout_raw = b"".join(chunk.stdout_raw for chunk in chunks)
    job.stderr_raw = b"".join(chunk.stderr_raw for chunk in chunks)
    job.truncated = any(chunk.truncated for chunk in chunks)
    job._text = None
    return job


def _live(on_stdout: Any, on_stderr: Any, wait: bool) -> bool:
    live = on_stdout is not None or on_stderr is not None
    if live and not wait:
        raise ValueError("on_stdout and on_stderr need the wait. With wait=False, read the output with job.stream().")
    return live


def _collect(job: SandboxJob, limit: _Wait, on_stdout: Any = None, on_stderr: Any = None) -> SandboxJob:
    """Read all output to the end of a command, and pass it on as it comes."""
    chunks = []
    for chunk in _follow(job, None, limit):
        chunks.append(chunk)
        for text, call in ((chunk.stdout, on_stdout), (chunk.stderr, on_stderr)):
            if text and call:
                call(text)
    return _joined(chunks)


async def _collect_async(job: SandboxJob, limit: _Wait, on_stdout: Any, on_stderr: Any) -> SandboxJob:
    chunks = []
    async for chunk in _follow_async(job, None, limit):
        chunks.append(chunk)
        for text, call in ((chunk.stdout, on_stdout), (chunk.stderr, on_stderr)):
            if text and call:
                result = call(text)
                if inspect.isawaitable(result):
                    await result
    return _joined(chunks)


def _whole(job: SandboxJob, limit: _Wait) -> SandboxJob:
    """One answer has up to 1 MiB of a command's output. While its sandbox
    runs, the logs have up to 8 MiB."""
    try:
        every = _collect(job, limit)
    except (HeavenError, SandboxTimeout):
        return job  # The result is known, and says that some output is missing.
    return every if every._size > job._size else job


def _finish(job: SandboxJob, limit: _Wait) -> SandboxJob:
    job = _wait(job, limit)
    return (_whole(job, limit) if job.truncated else job)._check()


async def _finish_async(job: SandboxJob, limit: _Wait) -> SandboxJob:
    job = await _wait_async(job, limit)
    return (await asyncio.to_thread(_whole, job, limit) if job.truncated else job)._check()

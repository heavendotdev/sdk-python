"""What sandboxes, commands and files do, for both clients. Every coroutine
takes the way to wait (``io``, from client.py) first, so the rules for waits,
retries, streams, input and cleanup exist once. The public classes in
sandboxes.py, async_sandboxes.py and files.py only name the options."""
from __future__ import annotations

import asyncio
import codecs
import contextlib
import copy
import inspect
import math
import threading
import time
from dataclasses import dataclass
from typing import (Any, AsyncIterator, Callable, Coroutine, Dict, Iterator, List, Mapping, Optional, Sequence, Set, Tuple,
                    TypedDict, TypeVar, Union, cast)

from . import _contract, _wire
from .client import GRACE, RECONNECT, block, send
from .errors import HeavenError

# The request for each change, and the state that it is meant to end in.
_CHANGES = {"start": (_contract.start_request, "running"), "resume": (_contract.resume_request, "running"),
            "fork": (_contract.fork_request, "running"), "stop": (_contract.stop_request, "stopped"),
            "pause": (_contract.pause_request, "paused")}
# The states of a new sandbox that nobody can have used yet. Heaven answers a
# create or fork that repeats an earlier key with what became of the first one.
_UNUSED = ("queued", "starting")
_POLL = 0.25
# How long the request that starts a command may wait for its end, in seconds.
# Most commands take one request. What takes longer is read by its job ID,
# which no lost answer can repeat.
_FIRST = 1
# The least time between two reads of output that is still being written.
_OUTPUT = 0.1
# How long a change is waited for, in seconds.
WAIT = 300.0
_T = TypeVar("_T")


@dataclass(frozen=True)
class SandboxReason:
    """Why something is in a state that you did not ask for. Branch on
    ``code`` and show ``message``."""

    code: str
    message: str


@dataclass(frozen=True)
class SandboxCopy:
    """What ``upload`` or ``download`` copied."""

    #: The number of files and links.
    files: int
    #: Sockets, pipes and devices, which cannot be copied, and after a download
    #: names that this computer cannot tell from an earlier one, such as
    #: ``readme`` after ``README``.
    skipped: List[str]
    #: Files that a program wrote to during the copy. Check them.
    changed: List[str]


class _JobPlace(TypedDict):
    sandbox: str
    job: str


class SandboxJobReference(_JobPlace, total=False):
    """What finds a command again from any program and any SDK, as JSON. It
    holds no key and no address. ``after`` is the ``next`` of the last output
    that was read, if any was."""

    after: str


class SandboxOptions(TypedDict, total=False):
    """The options of ``create``, as keywords or as a dict of them."""

    size: Optional[str]
    nested: Optional[bool]
    stop_after_seconds: Optional[int]
    idle_timeout_seconds: Optional[int]
    labels: Optional[Mapping[str, str]]
    budget_micros: Optional[int]
    outbound: Optional[str]
    snapshot: Optional[str]
    template: Optional[str]
    template_digest: Optional[str]
    queue_timeout_seconds: Optional[int]
    wait: bool
    timeout: Optional[float]
    idempotency_key: Optional[str]


class SandboxTimeout(TimeoutError):
    """The wait ended first. Heaven carries on, so you can call
    ``handle.wait()`` again. ``handle`` is the sandbox or command as it was
    last seen."""

    def __init__(self, handle: Any, message: Optional[str] = None):
        self.handle = handle
        message = message or ("The wait ended before the work did. The work carries on. "
                              "Call wait() on this error's handle to go on waiting.")
        # A start that waits for room, for example, says so.
        super().__init__(f"{message} Last reported: {handle.reason.message}" if handle.reason else message)


class SandboxFailed(HeavenError):
    """A change or a command ended without its result. ``handle`` is the
    sandbox or command as it ended."""

    def __init__(self, handle: Any, message: str):
        if isinstance(handle, JobCore):
            super().__init__(message, code="job_failed", state=handle.state, job=handle.id)
        else:
            super().__init__(message, code="sandbox_failed", state=handle.state, run=handle.run)
        self.handle = handle


def _reason(status: Mapping[str, Any]) -> Optional[SandboxReason]:
    reason = status.get("reason")
    return SandboxReason(reason["code"], reason["message"]) if reason else None


# ---- Waiting


class _Wait:
    """The end of a wait, and when its last request began."""

    def __init__(self, timeout: Optional[float], handle: Any = None, message: Optional[str] = None):
        self.end = math.inf if timeout is None else time.monotonic() + timeout
        self.last = -math.inf
        self.handle = handle
        self.message = message
        #: The sandbox and the run that a create or fork began, as long as
        #: every answer had just these and nobody can have used them.
        self.unused: Optional[Tuple[str, str]] = None

    def saw(self, current: Any) -> None:
        self.handle = current
        if self.unused and (current.state not in _UNUSED or (current.id, current.run) != self.unused):
            self.unused = None

    def remaining(self) -> float:
        left = self.end - time.monotonic()
        if left <= 0:
            raise SandboxTimeout(self.handle, self.message)
        return left

    def hold(self) -> int:
        """Whole seconds for Heaven to hold an answer that must arrive a
        second before the wait ends."""
        return max(0, int(min(_contract.MAX_WAIT_SECONDS, self.end - time.monotonic() - 1)))

    def first(self, holds: bool, longest: int = _contract.MAX_WAIT_SECONDS) -> int:
        """How long to hold the answer to the request that starts the work."""
        self.last = time.monotonic()
        return min(longest, self.hold()) if holds else 0

    def pause(self) -> float:
        """How long to wait before the next read. One that Heaven holds goes
        at once, but no sooner than a poll after the request before it."""
        left = self.remaining()
        pause = _POLL - (time.monotonic() - self.last) if self.hold() else _POLL
        return max(0.0, min(pause, left))


async def _settled(io: Any, current: Any, limit: _Wait) -> Any:
    """The sandbox or command once Heaven is done with it."""
    limit.saw(current)
    while current._waiting:
        await io.sleep(limit.pause())
        limit.last = time.monotonic()
        current = await current._read(io, limit.hold(), limit.remaining)
        limit.saw(current)
    return current


def _after(error: BaseException, earlier: BaseException) -> None:
    """Let the traceback of ``error`` end with what went wrong before it,
    which can have been in another task or thread."""
    while error is not earlier:
        shown = error.__cause__ or (None if error.__suppress_context__ else error.__context__)
        if shown is None:
            error.__context__, error.__suppress_context__ = earlier, False
            return
        error = shown


async def _discard(io: Any, box: Any, error: Optional[BaseException], why: str, hold: int = 0) -> Any:
    """Send the delete of a sandbox that nobody goes on with because of
    ``error``, if any. If that fails, or takes longer than a caller that was
    cancelled should wait, the new error names the sandbox."""
    hurry = error is not None and not isinstance(error, Exception)
    limit = _Wait(GRACE if hurry else None, box)
    try:
        return await box._send_delete(io, 0 if hurry else hold, remaining=limit.remaining)
    except (Exception, asyncio.CancelledError) as refused:
        cause = refused
    failed = HeavenError(f"Sandbox {box.id} {why}, and deleting it failed. It can still run and cost money, so delete it by "
                         "that ID.", code="cleanup_failed", run=box.run)
    failed.sandbox = box.id
    if error is not None:
        _after(cause, error)
    # Raised out here, so that its __context__ is ``error`` too.
    raise failed from cause


def _keep(error: BaseException, box: Any, why: str) -> None:
    """Have ``error``, which ended the wait for a new sandbox, say that the
    sandbox is still there. Raises the one that takes the place of a
    timeout."""
    goes_on = f"Sandbox {box.id} {why}, so it was not deleted. It can still run and cost money."
    if isinstance(error, SandboxTimeout):
        raise SandboxTimeout(error.handle, f"The sandbox did not start in time. {goes_on} "
                             "Call wait() on this error's handle to go on waiting.") from error
    if isinstance(error, HeavenError):
        error.sandbox = box.id
        if not isinstance(error, SandboxFailed):
            error.message = f"{error.message} {goes_on}"
            error.args = (error.message,)


async def _abandon(io: Any, box: Any, unused: bool, error: BaseException) -> None:
    """Delete a new sandbox that nobody got because of ``error``. Otherwise
    it could go on or start later, and cost money unnoticed. Raises what says
    more than ``error`` does."""
    if isinstance(error, SandboxFailed) and error.state in ("deleted", "failed"):
        return
    if not unused:
        return _keep(error, box, "can have work in it")
    await _discard(io, box, error, "did not start")
    if isinstance(error, SandboxTimeout):
        raise SandboxTimeout(error.handle, "The sandbox did not start in time, so it was deleted. "
                             "Set a longer timeout, or use wait=False to keep it in the queue.") from error


def _check_run(box: Any, key: str) -> None:
    """Refuse the answer to a create or fork that is waited for and does not
    say for what. Only a lookup can find a sandbox that has no run yet. It is
    not known then what was made, so it stays, and ``key`` finds it."""
    if box._waiting and not box.run:
        error = HeavenError(f"Heaven's answer does not say which run of sandbox {box.id} to wait for. The sandbox can run and "
                            f"cost money. Send the same request again with idempotency key {key} to find out. It is never "
                            "made twice.", code="no_answer", idempotency_key=key, outcome_unknown=True)
        error.sandbox = box.id
        raise error


async def _started(io: Any, sending: Coroutine[Any, Any, Any], key: str, ours: bool, wait: bool,
                   timeout: Optional[float]) -> Any:
    """A new sandbox once it runs. A caller that is cancelled or gives up
    leaves none behind, or gets an error that says which one. ``ours`` says
    that nobody else can have used ``key``. With a key of the caller's own,
    a sandbox is only deleted if every answer had it in its first run and
    before any use."""
    box, cancelled = await io.accepted(sending)
    if box is None:
        raise HeavenError("The start of a sandbox was cancelled before Heaven gave a clear answer. The sandbox can exist and "
                          f"cost money. Send the same request with idempotency key {key} to find out, and delete it if it "
                          "has no work in it.",
                          code="cleanup_failed", idempotency_key=key, outcome_unknown=True) from cancelled
    if wait:
        try:
            _check_run(box, key)
        except HeavenError as error:
            raise error from cancelled
    limit = _Wait(timeout)
    limit.unused = (box.id, box.run) if box.run else None
    limit.saw(box)
    try:
        if cancelled is not None:
            raise cancelled
        return (await _settled(io, box, limit))._check() if wait else box
    except BaseException as error:
        await io.finished(_abandon(io, box, ours or limit.unused is not None, error))
        raise


# ---- Lists that come in pages

_Page = Callable[[Optional[str]], Coroutine[Any, Any, Tuple[List[_T], Optional[str]]]]


class _Cursor:
    """Where a list goes on, or ``None`` at both of its ends. A page can be
    short or empty and still have a next one: only its cursor says."""

    def __init__(self) -> None:
        self.at: Optional[str] = None
        self._asked: Set[str] = set()

    def move(self, after: Optional[str]) -> None:
        """Go to the next page, which must not be one that was read."""
        self.at = after or None
        if self.at in self._asked:
            raise HeavenError("Heaven's answer leads back to a page of this list that was read already, so the list ended "
                              "before it repeated any. Read it again in a moment.", code="no_answer")
        if self.at:
            self._asked.add(self.at)


def each(page: _Page[_T]) -> Iterator[_T]:
    """Every entry of a list. ``page`` reads the entries from a cursor on and
    the cursor of the next page."""
    cursor = _Cursor()
    while True:
        entries, after = block(page(cursor.at))
        cursor.move(after)
        yield from entries
        if not cursor.at:
            return


async def each_async(page: _Page[_T]) -> AsyncIterator[_T]:
    cursor = _Cursor()
    while True:
        entries, after = await page(cursor.at)
        cursor.move(after)
        for entry in entries:
            yield entry
        if not cursor.at:
            return


# ---- The project's sandboxes


class ApiCore:
    #: The client's own kind of sandbox and command.
    _box: Any
    _job: Any

    def __init__(self, client: Any):
        self._client = client

    async def _get(self, io: Any, ask: _contract.Request, *, run: Optional[str] = None, job: Optional[str] = None,
                   remaining: Optional[Callable[[], float]] = None) -> Any:
        # Part of a wait that has begun, so it outlasts a lost connection.
        reconnect = RECONNECT if remaining else 0
        try:
            return await send(io, self._client, ask, remaining=remaining, reconnect=reconnect)
        except HeavenError as error:
            # Name what the read was about.
            error.run, error.job = run or error.run, job or error.job
            raise

    async def _create(self, io: Any, ask: _contract.Request, wait: bool, timeout: Optional[float],
                      idempotency_key: Optional[str]) -> Any:
        key = idempotency_key or self._client.new_idempotency_key()

        async def accept() -> Any:
            return self._box(self, await send(io, self._client, ask, idempotency_key=key), "running")

        return await _started(io, accept(), key, idempotency_key is None, wait, timeout)

    async def _get_or_create(self, io: Any, name: str, *, wait: bool = True, timeout: Optional[float] = WAIT,
                             idempotency_key: Optional[str] = None, **options: Any) -> Tuple[Any, bool]:
        ask = _wire.create_request(name, **options)
        box = await self._find(io, name)
        if box is not None:
            return box, False
        key = idempotency_key or self._client.new_idempotency_key()
        try:
            box = self._box(self, await send(io, self._client, ask, idempotency_key=key), "running")
        except HeavenError as error:
            if error.code != "name_taken":
                raise
            taken = error
        else:
            if wait:
                _check_run(box, key)
            return await self._shared(io, box, timeout) if wait else box, True
        # Somebody else made it since.
        box = await self._find(io, name)
        if box is None:
            raise taken
        return box, False

    async def _shared(self, io: Any, box: Any, timeout: Optional[float]) -> Any:
        """A new sandbox with a name that others look for, once it runs. They
        can have it by now, so whatever ends the wait leaves it alone."""
        try:
            return (await _settled(io, box, _Wait(timeout)))._check()
        except (SandboxTimeout, HeavenError) as error:
            _keep(error, box, "was created and others can use it")
            raise

    async def _find(self, io: Any, name: str) -> Any:
        try:
            box = await self._get_box(io, name)
        except HeavenError as error:
            if error.code != "not_found":
                raise
            return None
        # Heaven also finds a sandbox by its ID, even one that was deleted.
        if box.name != name:
            raise HeavenError(f"{name!r} is the ID of sandbox {box.name!r} and not a name, so nothing was created. Read it with "
                              "get.", code="invalid_request", field="name")
        return box

    async def _get_box(self, io: Any, sandbox: str) -> Any:
        return self._box(self, await self._get(io, _contract.status_request(sandbox)))

    async def _get_run(self, io: Any, run: str) -> Any:
        return self._box(self, await self._get(io, _contract.run_request(run), run=run))

    def _pages(self, io: Any, state: Union[str, Sequence[str], None], labels: Optional[Mapping[str, str]]) -> _Page[Any]:
        fields = _wire.list_fields(state, labels)

        async def page(cursor: Optional[str]) -> Tuple[List[Any], Optional[str]]:
            reply = await self._get(io, _contract.list_request(**fields, cursor=cursor))
            return [self._box(self, status) for status in reply["sandboxes"]], reply.get("next_cursor")

        return page

    async def _reattach(self, io: Any, reference: Mapping[str, Any], box: Any = None) -> Any:
        """The command of a reference, in ``box`` if the caller has it."""
        sandbox, job, after = _wire.job_reference(reference)
        # Only the command. A key that may read results may not read sandboxes.
        status = await self._get(io, _contract.result_request(sandbox, job), job=job)
        found = self._job(self, box, {**status, "sandbox": status.get("sandbox") or sandbox})
        found._after = after
        return found

    async def _snapshots(self, io: Any) -> List[Dict[str, Any]]:
        snapshots: List[Dict[str, Any]] = []
        cursor = _Cursor()
        while True:
            reply = await self._get(io, _contract.snapshots_request(cursor=cursor.at))
            snapshots += reply["snapshots"]
            cursor.move(reply.get("next_cursor"))
            if not cursor.at:
                return snapshots

    async def _delete_snapshot(self, io: Any, name: str, idempotency_key: Optional[str]) -> Dict[str, Any]:
        reply: Dict[str, Any] = await send(io, self._client, _contract.delete_snapshot_request(name),
                                           idempotency_key=idempotency_key)
        return reply


def batch(commands: Sequence[str], max_concurrency: int, options: Mapping[str, Any]) -> Tuple[str, ...]:
    """The commands of a batch, checked with the options of its sandboxes."""
    if options.get("idempotency_key") is not None:
        raise ValueError("run_batch takes no idempotency_key. One key would give all commands the same sandbox, and the first to end "
                         "would delete it under the others. Nothing was sent.")
    if type(max_concurrency) is not int or max_concurrency < 1:
        raise ValueError("max_concurrency must be a whole number from 1 up.")
    if isinstance(commands, (str, bytes)) or any(not isinstance(c, str) or not c.strip() for c in commands):
        raise ValueError("Pass a list of commands, none of them empty.")
    return tuple(commands)


def batch_error(failed: Sequence[BaseException]) -> BaseException:
    """What a batch raises. A sandbox that is left can cost money, so that
    counts for more than what went wrong first."""
    left = [error for error in failed if isinstance(error, HeavenError) and error.code == "cleanup_failed"]
    if not left:
        return failed[0]
    error = left[0]
    error.message = " ".join(each.message for each in left)
    error.args = (error.message,)
    error.details["sandboxes"] = [each.sandbox for each in left if each.sandbox]
    others = [each for each in failed if each not in left]
    if others:
        _after(error, others[0])
    return error


# ---- One sandbox


class BoxCore:
    def __init__(self, api: Any, status: Dict[str, Any], goal: Optional[str] = None):
        self._api = api
        self._goal = goal
        self.status = status
        self.id: str = status["sandbox"]
        self.name: str = status["name"]
        self.state: str = status["state"]
        self.reason = _reason(status)
        self.run: Optional[str] = status["run"]
        #: The run that a wait follows, the first one that it knew of.
        self._followed = self.run
        self.labels: Dict[str, str] = status["labels"]
        self.created_at: str = status["created_at"]
        self.restarted_at: Optional[str] = status.get("restarted_at")

    def __repr__(self) -> str:
        return f"{type(self).__name__}(id={self.id!r}, name={self.name!r}, state={self.state!r})"

    @property
    def _waiting(self) -> bool:
        return self.state in _contract.SANDBOX_WAITING

    async def _send(self, io: Any, ask: _contract.Request, **options: Any) -> Any:
        return await send(io, self._api._client, ask, **options)

    def _new(self, status: Dict[str, Any], goal: Optional[str] = None) -> Any:
        return type(self)(self._api, status, goal)

    async def _read(self, io: Any, hold: int, remaining: Callable[[], float]) -> Any:
        run = self._followed
        # A sandbox that was only just accepted can have no run yet. Its ID
        # finds it until then. Its name can become another one's.
        ask = (_contract.run_request(run, wait_seconds=hold or None) if run else
               _contract.status_request(self.id, wait_seconds=hold or None))
        box = self._new(await self._api._get(io, ask, run=run, remaining=remaining), self._goal)
        box._followed = run or box.run
        return box

    def _check(self) -> Any:
        # A sandbox that never started left nothing to delete.
        if self._goal in (None, self.state) or self._goal == "deleted" and self.state == "failed":
            return self
        why = f" {self.reason.message}" if self.reason else ""
        raise SandboxFailed(self, f"Sandbox {self.id} is {self.state}, not {self._goal}.{why}")

    async def _wait(self, io: Any, timeout: Optional[float]) -> Any:
        return (await _settled(io, self, _Wait(timeout)))._check()

    async def _change(self, io: Any, action: str, wait: bool, timeout: Optional[float], idempotency_key: Optional[str],
                      **fields: Any) -> Any:
        """Send a change that ends in a state of its own."""
        build, goal = _CHANGES[action]
        ask: _contract.Request = build(self.id, **fields)
        box = self._new(await self._send(io, ask, idempotency_key=idempotency_key), goal)
        return await box._wait(io, timeout) if wait else box

    async def _fork(self, io: Any, wait: bool, timeout: Optional[float], idempotency_key: Optional[str],
                    **fields: Any) -> Any:
        key = idempotency_key or self._api._client.new_idempotency_key()
        accept = self._change(io, "fork", False, None, key, **fields, source_run=self.run)
        return await _started(io, accept, key, idempotency_key is None, wait, timeout)

    async def _update(self, io: Any, idempotency_key: Optional[str], **fields: Any) -> Any:
        return self._new(await self._send(io, _contract.update_request(self.id, **fields), idempotency_key=idempotency_key))

    async def _cancel(self, io: Any, idempotency_key: Optional[str]) -> Any:
        return self._new(await self._send(io, _contract.cancel_request(self.run or ""), idempotency_key=idempotency_key))

    async def _send_delete(self, io: Any, hold: int, **options: Any) -> Any:
        ask = _contract.delete_request(self.id, wait_seconds=hold or None)
        return self._new(await self._send(io, ask, **options), "deleted")

    async def _delete(self, io: Any, wait: bool, timeout: Optional[float], idempotency_key: Optional[str]) -> Any:
        limit = _Wait(timeout)
        box = await self._send_delete(io, limit.first(wait), idempotency_key=idempotency_key)
        return (await _settled(io, box, limit))._check() if wait else box

    async def _leave(self, io: Any, error: Optional[BaseException]) -> None:
        """Delete this sandbox at the end of its block. A task that was
        cancelled only makes sure that it will be deleted."""
        limit = _Wait(WAIT)
        # In an event loop the answer is not held, so that a second
        # cancellation finds the delete accepted.
        hold = 0 if io.suspends else limit.first(True)
        box = await io.finished(_discard(io, self, error, "is not needed any more", hold))
        if not isinstance(error, asyncio.CancelledError):
            (await _settled(io, box, limit))._check()

    async def _snapshot(self, io: Any, name: str, timeout: float, idempotency_key: Optional[str]) -> Dict[str, Any]:
        limit = _Wait(timeout)
        source = (await _settled(io, self, limit))._check()
        key = idempotency_key or self._api._client.new_idempotency_key()
        ask = _contract.snapshot_request(self.id, snapshot=name, source_run=source.run)
        while True:
            try:
                reply: Dict[str, Any] = await self._send(io, ask, remaining=limit.remaining, idempotency_key=key)
                return reply
            except HeavenError as error:
                if error.code != "snapshot_uploading":
                    raise
                pause = error.retry_after_seconds or 1
            await io.sleep(min(pause, limit.remaining()))

    async def _exec(self, io: Any, command: str, *, cwd: Optional[str], env: Optional[Mapping[str, str]],
                    stdin: Union[str, bytes, None], stdin_open: bool, stdin_timeout_seconds: Optional[int],
                    execution_timeout_seconds: Optional[int], on_stdout: Any, on_stderr: Any, wait: bool,
                    timeout: Optional[float], idempotency_key: Optional[str]) -> Any:
        live = on_stdout is not None or on_stderr is not None
        if live and not wait:
            raise ValueError("on_stdout and on_stderr need the wait. With wait=False, read the output with job.stream().")
        if stdin_open and wait:
            raise ValueError("stdin_open needs wait=False. Otherwise exec would wait for a command that waits for your input.")
        if stdin_open and stdin is not None:
            # Two ways to send the first input would need two rules for where
            # the next one begins. No SDK takes both.
            raise ValueError("Pass stdin or stdin_open, not both. With stdin_open, send the first input with write_stdin.")
        limit = _Wait(timeout)
        key = _wire.segment(idempotency_key or self._api._client.new_idempotency_key(), "idempotency key")
        ask = _wire.exec_request(self.id, command, cwd=cwd, env=env, stdin=stdin, stdin_open=stdin_open,
                                 stdin_timeout_seconds=stdin_timeout_seconds,
                                 execution_timeout_seconds=execution_timeout_seconds,
                                 hold=limit.first(wait and not live, _FIRST))
        cancelled: Optional[BaseException] = None
        sending = self._send(io, ask, idempotency_key=key)
        try:
            if io.adopts and idempotency_key is None:
                status, cancelled = await io.accepted(sending)
            else:
                status = await sending
        except HeavenError as error:
            # The key is also the job ID, so the command can be looked up.
            if error.outcome_unknown:
                error.job = key
            raise
        if cancelled is not None:
            await io.finished(self._call_off(io, key, status))
            raise cancelled
        job = self._api._job(self._api, self, status)
        if stdin_open:
            # With a key of the caller's own, the command can be an earlier one.
            job._input = Input(None if idempotency_key else 0)
        if not wait:
            return job
        return (await _collected(io, job, limit, on_stdout, on_stderr))._check() if live else await _finished(io, job, limit)

    async def _call_off(self, io: Any, job: str, status: Optional[Dict[str, Any]]) -> None:
        """End a command whose ``exec`` was cancelled before anybody had it or
        knew its ID. ``status`` is Heaven's answer, if it came."""
        if status is not None and status["state"] not in _contract.JOB_WAITING:
            return
        limit = _Wait(GRACE, self)
        try:
            await self._send(io, _contract.cancel_job_request(self.id, job), remaining=limit.remaining)
        except (Exception, asyncio.CancelledError) as cause:
            started = "may have started" if status is None else "has started"
            raise HeavenError(f"The exec was cancelled, but its command {started} as job {job}, and ending that failed. Look "
                              f"at it with result({job!r}).", code="cleanup_failed", job=job, idempotency_key=job,
                              outcome_unknown=status is None) from cause

    async def _result(self, io: Any, job: str) -> Any:
        return self._api._job(self._api, self, await self._api._get(io, _contract.result_request(self.id, job), job=job))

    async def _logs(self, io: Any, job: str, after: Optional[str]) -> Any:
        ask = _contract.logs_request(self.id, job, after=after or None)
        chunk = self._api._job(self._api, self, await self._api._get(io, ask, job=job))
        chunk._keep_place(after)
        return chunk

    async def _read_file(self, io: Any, path: str) -> bytes:
        content: bytes = await self._api._get(io, _contract.download_request(self.id, path=path))
        return content

    async def _write_file(self, io: Any, path: str, data: Union[str, bytes], idempotency_key: Optional[str]) -> int:
        content = data.encode() if isinstance(data, str) else data
        # Heaven refuses a larger one before it has read it all, so its answer
        # can be lost, and sending the file again would not help.
        if len(content) > _wire.FILE:
            raise HeavenError(f"write_file carries up to 1 MiB, and this file has {len(content)} bytes. "
                              "Save it on this computer and copy it with upload.", code="too_large")
        ask = _contract.upload_request(self.id, path=path, content=content)
        size: int = (await self._send(io, ask, idempotency_key=idempotency_key))["bytes"]
        return size

    async def _transfer(self, io: Any, step: Dict[str, Any], run: Optional[str], data: Optional[bytes]) -> Dict[str, Any]:
        if data is not None and len(data) > _wire.PART:
            raise ValueError("A chunk has up to 512 KiB.")
        ask = _contract.transfer_request(self.id, transfer=cast(_contract.TransferStep, step), data=data, run=run)
        result: Dict[str, Any] = await self._send(io, ask)
        if result.get("data") is not None:
            result["data"] = _contract.decoded(result["data"], "base64")
        return result

    async def _storage(self, io: Any) -> Dict[str, Any]:
        reply: Dict[str, Any] = await self._api._get(io, _contract.storage_request(self.id))
        return reply

    async def _preview(self, io: Any, idempotency_key: Optional[str], **fields: Any) -> Dict[str, Any]:
        ask = _contract.preview_request(self.id, **fields)
        return _wire.with_origin(await self._send(io, ask, idempotency_key=idempotency_key))

    async def _previews(self, io: Any) -> List[Dict[str, Any]]:
        reply = await self._api._get(io, _contract.previews_request(self.id))
        return [_wire.with_origin(preview) for preview in reply["previews"]]

    async def _withdraw(self, io: Any, name: str, revision: int, idempotency_key: Optional[str]) -> bool:
        ask = _contract.withdraw_request(self.id, name=name, revision=revision)
        withdrawn: bool = (await self._send(io, ask, idempotency_key=idempotency_key))["withdrawn"]
        return withdrawn


# ---- One command


class Input:
    """Where the next part of a command's input begins, as far as this
    program knows. All handles of a command that come from one exec share
    it."""

    def __init__(self, at: Optional[int] = None, known: int = 0, unfinished: Optional[bytes] = None):
        #: ``None`` for a command that may have input from elsewhere.
        self.at = at
        #: How far the input goes that this program sent, or that the command
        #: had when the caller said where to write.
        self.known = known
        #: The data of a write that did not end, of which the command may have
        #: a part.
        self.unfinished = unfinished
        # Who writes holds one of these, a task the second.
        self.lock = threading.Lock()
        self.turn: Optional[asyncio.Lock] = None

    def __reduce__(self) -> Tuple[Any, ...]:
        return Input, (self.at, self.known, self.unfinished)


class JobCore:
    def __init__(self, api: Any, box: Any, status: Dict[str, Any], text: Optional[Sequence[Any]] = None):
        self._api = api
        #: ``None`` for a command that was found by a reference.
        self._box = box
        # A name can move to another sandbox, and an ID never does.
        self.sandbox_id: str = box.id if box is not None else status["sandbox"]
        self.id: str = status["job"]
        self.state: str = status["state"]
        self.reason = _reason(status)
        self.exit_code: Optional[int] = status["exit_code"]
        self.stdout_raw = _contract.decoded(status["stdout"], status["encoding"])
        self.stderr_raw = _contract.decoded(status["stderr"], status["encoding"])
        self.truncated: bool = status["truncated"]
        self.next: str = status["next"]
        self._text: Optional[List[str]] = None
        if text:
            # A read can end in the middle of a character. The decoders keep it.
            self._text = [decoder.decode(raw) for decoder, raw in zip(text, (self.stdout_raw, self.stderr_raw))]
        self._input = Input()
        # Where a stream begins, for a command found by a reference.
        self._after: Optional[str] = None

    def __repr__(self) -> str:
        return f"{type(self).__name__}(id={self.id!r}, state={self.state!r}, exit_code={self.exit_code!r})"

    @property
    def sandbox(self) -> Any:
        if self._box is None:
            raise AttributeError(f"Only command {self.id} was read, not its sandbox. Read that with get(job.sandbox_id), which "
                                 "needs the status permission.")
        return self._box

    @property
    def stdout(self) -> str:
        return self._text[0] if self._text else self.stdout_raw.decode("utf-8", errors="replace")

    @property
    def stderr(self) -> str:
        return self._text[1] if self._text else self.stderr_raw.decode("utf-8", errors="replace")

    def reference(self, after: Optional[str] = None) -> SandboxJobReference:
        """What finds this command again from another program, also with
        another SDK. Save it as JSON and pass it to ``reattach``. It holds no
        key and no address.

        Pass the ``next`` of the last output that you are done with as
        ``after``, so a stream goes on from there. Without it a stream
        starts at the beginning. Keep the output itself as ``stdout_raw``
        and ``stderr_raw``: a cursor can stand in the middle of a character,
        so only the bytes of two programs join without a loss."""
        reference: SandboxJobReference = {"sandbox": self.sandbox_id, "job": self.id}
        if after:
            reference["after"] = after
        return reference

    @property
    def _waiting(self) -> bool:
        return self.state in _contract.JOB_WAITING

    @property
    def _size(self) -> int:
        return len(self.stdout_raw) + len(self.stderr_raw)

    def _keep_place(self, after: Optional[str]) -> None:
        """An answer that only says that output is missing can come from a
        node that did not answer Heaven in time. Its ``next`` stays where the
        read began, so a later read can still get the output."""
        if self.truncated and not self._size:
            self.next = after or ""

    def _again(self, status: Dict[str, Any], text: Optional[Sequence[Any]] = None) -> Any:
        """This command from a later answer."""
        job = type(self)(self._api, self._box, status, text)
        job.sandbox_id, job._input, job._after = self.sandbox_id, self._input, self._after
        return job

    async def _read(self, io: Any, hold: int, remaining: Callable[[], float]) -> Any:
        ask = _contract.result_request(self.sandbox_id, self.id, wait_seconds=hold or None)
        return self._again(await self._api._get(io, ask, job=self.id, remaining=remaining))

    def _check(self) -> Any:
        if self.exit_code is None:
            why = self.reason.message if self.reason else f"Its state is {self.state}."
            raise SandboxFailed(self, f"Command {self.id} has no exit code. {why}")
        return self

    async def _wait(self, io: Any, timeout: Optional[float]) -> Any:
        return await _finished(io, self, _Wait(timeout))

    async def _stream(self, io: Any, after: Optional[str]) -> AsyncIterator[Any]:
        reader = Follow(self, self._after if after is None else after)
        while not reader.done:
            chunk = await reader.read(io)
            if reader.news:
                yield chunk

    async def _cancel(self, io: Any, force: bool, wait: bool, timeout: Optional[float]) -> Any:
        limit = _Wait(timeout)
        ask = _contract.cancel_job_request(self.sandbox_id, self.id, force=force, wait_seconds=limit.first(wait) or None)
        job = self._again(await send(io, self._api._client, ask))
        return await _settled(io, job, limit) if wait else job

    # The input goes in parts that say where they begin, so a part that is
    # sent again, by a retry or by the caller, gives the command nothing twice.
    # Heaven skips what the command has without comparing it. So bytes that
    # this program did not send only count when the caller names a position.
    # Once the command has ended, Heaven answers with the offset it was asked
    # about. That says nothing about how much the command got.

    @contextlib.asynccontextmanager
    async def _turn(self, io: Any, limit: _Wait) -> AsyncIterator[None]:
        """One write at a time, or the parts of two would take the same place.
        The time limit of a write counts from before this."""
        state, left = self._input, limit.remaining()
        lock: Any = state.lock
        if io.suspends:
            # Made here, because Python 3.9 ties a lock to the loop it is made in.
            lock = state.turn = state.turn or asyncio.Lock()
            try:
                taken = await asyncio.wait_for(lock.acquire(), None if left == math.inf else left)
            except asyncio.TimeoutError:
                taken = False
        else:
            taken = lock.acquire(timeout=min(left, threading.TIMEOUT_MAX))
        if not taken:
            raise SandboxTimeout(limit.handle, limit.message)
        try:
            yield
        finally:
            lock.release()

    async def _write_stdin(self, io: Any, data: Union[str, bytes], offset: Optional[int], timeout: Optional[float]) -> int:
        raw = data.encode() if isinstance(data, str) else bytes(data)
        if not raw:
            return await self._stdin_offset(io, timeout)
        limit = _Wait(timeout, self, "The command did not take all of the input in time, and it carries on. "
                      "Call write_stdin again with the same data to go on. The command gets nothing twice.")
        async with self._turn(io, limit):
            return await self._write(io, raw, offset, limit)

    async def _write(self, io: Any, raw: bytes, offset: Optional[int], limit: _Wait) -> int:
        state = self._input
        if offset is None and state.unfinished not in (None, raw):
            raise self._unsettled("Call write_stdin again with the same data, or say with offset where this data begins. The "
                                  "command gets nothing twice.")
        before = state.at, state.known, state.unfinished
        start = state.at if offset is None else offset
        if start is None:
            start = await self._accepted(io, limit)
            if start:
                raise self._misplaced(start, "from another program, or from an earlier run of this one")
        state.at, state.unfinished = start, raw
        at, end, tries = start, start + len(raw), 0
        while True:
            asked, part = time.monotonic(), raw[at - start:at - start + _contract.MAX_INPUT_BYTES]
            state.known = max(state.known, at + len(part))
            reply = await self._send_input(io, at, part, False, limit)
            taken = reply["offset"]
            if reply["closed"] and (taken < end or offset is None and taken > state.known):
                state.at = state.unfinished = None
                raise self._closed(f"and not all of these {len(raw)} bytes are known to have arrived")
            if taken < start:
                state.at, state.known, state.unfinished = before
                raise self._misplaced(taken, f"so data that begins at {start} would leave a gap")
            if offset is not None:
                state.known = max(state.known, taken)
            elif taken > state.known:
                raise self._misplaced(taken, "and some of it is not from here", code="stdin_conflict")
            if taken >= end:
                break
            tries = 0 if taken > at else tries + 1
            at = max(at, taken)
            await self._back_off(io, asked, tries, limit)
        state.at, state.unfinished = end, None
        return end

    async def _stdin_offset(self, io: Any, timeout: Optional[float]) -> int:
        limit = _Wait(timeout, self, "Heaven did not say in time how much input the command has. Ask again.")
        async with self._turn(io, limit):
            return await self._accepted(io, limit)

    async def _close_stdin(self, io: Any, offset: Optional[int], timeout: Optional[float]) -> None:
        limit = _Wait(timeout, self, "The command is still taking earlier input, so its input is not closed yet. "
                      "Call close_stdin again.")
        async with self._turn(io, limit):
            await self._close(io, offset, limit)

    async def _close(self, io: Any, offset: Optional[int], limit: _Wait) -> None:
        state = self._input
        if offset is None and state.unfinished is not None:
            raise self._unsettled("An end now would make that part look like all of it. Call write_stdin again with the "
                                  "same data first, or cancel the command.")
        at = state.at if offset is None else offset
        if at is None or offset is not None or state.known > at:
            reply = await self._send_input(io, 0, b"", False, limit)
            if reply["closed"]:
                return
            if reply["offset"] != (at or 0):
                raise self._misplaced(reply["offset"], f"not {at or 0}, where this would end it", ends=True)
            at = reply["offset"]
        tries = 0
        while True:
            asked = time.monotonic()
            reply = await self._send_input(io, at, b"", True, limit)
            if reply["closed"]:
                state.at, state.unfinished = at, None
                return
            if reply["offset"] < at:
                raise self._misplaced(reply["offset"], f"not {at}, where this would end it", ends=True)
            tries += 1
            await self._back_off(io, asked, tries, limit)

    async def _accepted(self, io: Any, limit: _Wait) -> int:
        """How much input the command has. Asking changes nothing."""
        reply = await self._send_input(io, 0, b"", False, limit)
        if reply["closed"]:
            raise self._closed("and how much it got is not known")
        return reply["offset"]

    def _unsettled(self, then: str) -> HeavenError:
        """The refusal of anything else while the last write is in doubt."""
        at = self._input.at
        return HeavenError(f"The last write_stdin to command {self.id}, from offset {at}, did not end, so the command may "
                           f"have a part of its data. {then} Nothing was sent.", code="stdin_conflict", job=self.id,
                           details={"offset": at})

    def _misplaced(self, taken: int, why: str, code: str = "stdin_offset", ends: bool = False) -> HeavenError:
        then = (f"If that is all of it, pass offset={taken} to close_stdin." if ends else
                f"Pass offset={taken} to go on from there, or offset=0 to send the same input again from its start: what the "
                "command has is skipped.")
        return HeavenError(f"Command {self.id} has {taken} bytes of input, {why}. {then}", code=code, job=self.id,
                           details={"offset": taken})

    def _closed(self, then: str) -> HeavenError:
        return HeavenError(f"Command {self.id} takes no more input, {then}. It closed its input, it ended or it was started "
                           "without stdin_open. Read its result to see.", code="stdin_closed", job=self.id)

    async def _send_input(self, io: Any, offset: int, data: bytes, end: bool, limit: _Wait) -> _contract.InputResult:
        ask = _contract.input_request(self.sandbox_id, self.id, data=data, end=end, offset=offset)
        while True:
            try:
                reply: _contract.InputResult = await send(
                    io, self._api._client, ask, remaining=limit.remaining, reconnect=RECONNECT,
                    repeat="Send the same input again. The command gets nothing twice.")
                return reply
            except HeavenError as error:
                error.job = self.id
                # The command is slow to read, or its sandbox is being saved.
                if error.code != "sandbox_busy" or error.retry_after_seconds is None:
                    raise
                pause = error.retry_after_seconds
            await io.sleep(min(pause, limit.remaining()))

    async def _back_off(self, io: Any, asked: float, tries: int, limit: _Wait) -> None:
        """Heaven waits a moment for a command that is slow to read. When it
        answered at once instead, wait here, longer each time."""
        if tries and time.monotonic() - asked < 1:
            await io.sleep(min(_POLL * 2**min(tries - 1, 3), limit.remaining()))


class Follow:
    """Reads a command's output after one point, until it has ended and
    nothing is left. A lost answer is asked for again from the same place."""

    def __init__(self, job: Any, after: Optional[str], limit: Optional[_Wait] = None):
        self.job, self.after, self.limit = job, after or None, limit or _Wait(None)
        self.limit.handle = job
        # What is left to read is only known for a read from the start.
        self.seen: float = math.nan if self.after else 0
        self.cut = False
        self.text = [codecs.getincrementaldecoder("utf-8")("replace") for _ in range(2)]
        self.gap = 0.0
        self.done = False
        self.news = False

    async def read(self, io: Any) -> Any:
        """What is new, which can be nothing (``news``)."""
        pause = self.gap - (time.monotonic() - self.limit.last)
        if pause > 0:
            await io.sleep(min(pause, self.limit.remaining()))
        self.limit.remaining()
        self.limit.last = time.monotonic()
        ask = _contract.logs_request(self.job.sandbox_id, self.job.id, after=self.after,
                                     wait_seconds=self.limit.hold() or None)
        status = await self.job._api._get(io, ask, job=self.job.id, remaining=self.limit.remaining)
        chunk = self.job._again(status, self.text)
        size, ended = chunk._size, not chunk._waiting
        moved = _ahead(chunk.next, self.after)
        if size and not moved:
            raise HeavenError(f"Heaven sent output of command {self.job.id} from before {self.after!r} again, so the stream "
                              "ended before it repeated any. Read the result to get the output.", code="output_repeated",
                              job=self.job.id)
        before = self.after
        if moved or not self.after:
            self.after = chunk.next
        self.seen += size
        counts = status.get("stdout_bytes"), status.get("stderr_bytes")
        total = math.nan if None in counts else sum(counts)
        self.done = ended and (not size or self.seen == total)
        if self.done:
            # Half a character at the very end is all that there will be.
            chunk._text = [text + decoder.decode(b"", True) for text, decoder in zip(chunk._text, self.text)]
            # Heaven said that some is missing, or it never came.
            chunk.truncated = chunk.truncated or not self.cut and self.seen < total
        #: Whether the caller should see it: a loss is news, too.
        self.news = bool(size or chunk.truncated and (moved or self.done))
        self.cut = self.cut or self.news and chunk.truncated
        chunk._keep_place(before)
        # Output often comes in many small pieces. An answer without any was
        # not held.
        self.gap = 0.0 if ended or size > 64 * 1024 else _OUTPUT if size else _POLL
        return chunk


def _ahead(cursor: str, after: Optional[str]) -> bool:
    """Whether a cursor stands further on than another of the same command."""
    after = after or "0"
    numbers = cursor.isdigit() and after.isdigit()
    return int(cursor) > int(after) if numbers else cursor != after


async def _collected(io: Any, job: Any, limit: _Wait, on_stdout: Any = None, on_stderr: Any = None) -> Any:
    """Read all output to the end of a command, and pass it on as it comes."""
    chunks, reader = [], Follow(job, None, limit)
    while not reader.done:
        chunk = await reader.read(io)
        chunks.append(chunk)
        for text, call in ((chunk.stdout, on_stdout), (chunk.stderr, on_stderr)):
            if text and call:
                result = call(text)
                if io.suspends and inspect.isawaitable(result):
                    await result
    whole = copy.copy(chunks[-1])
    whole.stdout_raw = b"".join(chunk.stdout_raw for chunk in chunks)
    whole.stderr_raw = b"".join(chunk.stderr_raw for chunk in chunks)
    whole.truncated = any(chunk.truncated for chunk in chunks)
    whole._text = None
    return whole


async def _finished(io: Any, job: Any, limit: _Wait) -> Any:
    """A command's result once it has ended, with all of its output."""
    job = await _settled(io, job, limit)
    if job.truncated:
        # One answer has up to 1 MiB of a command's output. While its sandbox
        # runs, the logs have up to 8 MiB.
        try:
            every = await _collected(io, job, limit)
            job = every if every._size > job._size else job
        except (HeavenError, SandboxTimeout):
            pass  # The result is known, and says that some output is missing.
    return job._check()

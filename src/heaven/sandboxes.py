"""Project sandboxes. A wait polls by ticket or job and never submits work."""
from __future__ import annotations

import asyncio
import base64
import math
import re
import threading
from concurrent.futures import ThreadPoolExecutor
import time
from typing import TYPE_CHECKING, Any, AsyncIterator, Callable, Dict, Iterator, List, Optional, Sequence, Tuple, TypeVar, Union

from .errors import HeavenError

if TYPE_CHECKING:
    from .client import Heaven

_SANDBOXES = "/v1/sandboxes"
_TICKETS = "/v1/sandbox-tickets/"
_SEGMENT = re.compile(r"[A-Za-z0-9_-]{1,64}")
_T = TypeVar("_T", "Sandbox", "SandboxJob")

# What a finished wait must show: phase, outcome and persistence (None is any).
_Expected = Tuple[str, Optional[str], Optional[str]]
_RUNNING: _Expected = ("running", None, None)
_STOPPED: _Expected = ("closed", "suspended", "files")
_SUSPENDED: _Expected = ("closed", "suspended", "memory")
_DESTROYED: _Expected = ("closed", "destroyed", None)


def _segment(value: str, what: str) -> str:
    """One path segment. IDs, names, tickets and jobs are 1 to 64 ASCII letters, digits, `-` or `_`."""
    if not isinstance(value, str) or not _SEGMENT.fullmatch(value):
        raise ValueError(f"{what} {value!r} is not 1 to 64 ASCII letters, digits, '-' or '_'.")
    return value


class SandboxTimeout(TimeoutError):
    """The local wait expired. Resume waiting on `handle` or reconnect by ID."""

    def __init__(self, handle: Union[Sandbox, SandboxJob]):
        self.handle = handle
        key = handle.job if isinstance(handle, SandboxJob) else handle.ticket
        super().__init__(f"Still waiting for {key}. The server operation was left alone.")


class SandboxFailed(HeavenError):
    """A wait ended without the requested result. `handle` is the final snapshot."""

    def __init__(self, handle: Union[Sandbox, SandboxJob], message: str):
        key = handle.job if isinstance(handle, SandboxJob) else handle.ticket
        super().__init__(message, kind="sandbox_failed", operation_id=key)
        self.handle = handle


def _wait(self: _T, timeout: float = 60, *,
          waiting: Callable[[_T], bool] = lambda item: item.pending) -> _T:
    """Poll for completion for up to `timeout` seconds. Return a fresh snapshot."""
    current = self
    end = time.monotonic() + timeout
    while waiting(current):
        remaining = end - time.monotonic()
        if remaining <= 0:
            raise SandboxTimeout(current)
        time.sleep(min(0.25, remaining))
        remaining = end - time.monotonic()
        if remaining <= 0:
            raise SandboxTimeout(current)
        current = current._poll(remaining)
    current._check()
    return current


async def _wait_async(self: _T, timeout: float = 60) -> _T:
    """Await completion. Cancelling the await stops polling locally."""
    current = self
    end = time.monotonic() + timeout
    while current.pending:
        remaining = end - time.monotonic()
        if remaining <= 0:
            raise SandboxTimeout(current)
        await asyncio.sleep(min(0.25, remaining))
        remaining = end - time.monotonic()
        if remaining <= 0:
            raise SandboxTimeout(current)
        current = await asyncio.to_thread(current._poll, remaining)
    current._check()
    return current


class Sandboxes:
    """The project selected by the API key. Access through `client.sandboxes`."""

    def __init__(self, client: Heaven):
        self._client = client

    def _post(self, path: str, request_id: Optional[str], **fields: Any) -> Dict[str, Any]:
        body = {k: v for k, v in fields.items() if v is not None}
        return self._client.request("POST", path, body=body,
                                    request_id=request_id or self._client.new_request_id()).data

    def _get(self, endpoint: str, timeout: Optional[float] = None, operation: Optional[str] = None,
             **query: Any) -> Any:
        try:
            return self._client.request("GET", endpoint, query=query, timeout=timeout).data
        except HeavenError as error:
            # The GET may fail even though the earlier change was accepted.
            if error.operation_id is None:
                error.operation_id = operation
            raise

    def snapshots(self) -> List[Dict[str, Any]]:
        """List named disk saves and their expiration times in Unix nanoseconds."""
        return self._get("/v1/snapshots")["snapshots"]

    def delete_snapshot(self, name: str, *, request_id: Optional[str] = None) -> Dict[str, Any]:
        """Delete a snapshot. Its name stays reserved."""
        path = "/v1/snapshots/" + _segment(name, "Snapshot")
        response = self._client.request("DELETE", path, request_id=request_id or self._client.new_request_id())
        return response.data["snapshots"][0]

    def create(self, name: Optional[str] = None, *, size: Optional[str] = None,
               nested: Optional[bool] = None, template: Optional[str] = None,
               template_digest: Optional[str] = None, idle_seconds: Optional[int] = None, on_idle: Optional[str] = None, outbound: Optional[str] = None, snapshot: Optional[str] = None,
               budget_micros: Optional[int] = None, seconds: Optional[int] = None, wait: bool = True, timeout: float = 60,
               request_id: Optional[str] = None) -> Sandbox:
        """Create and wait for running. Use `wait=False` to return immediately after acceptance."""
        data = self._post(_SANDBOXES, request_id, name=name, size=size, seconds=seconds, budget_micros=budget_micros,
                          idle_seconds=idle_seconds, on_idle=on_idle, outbound=outbound, snapshot=snapshot, nested=nested, template=template, template_digest=template_digest)
        box = Sandbox(self, data, _RUNNING)
        return box.wait(timeout) if wait else box

    async def create_async(self, name: Optional[str] = None, *, size: Optional[str] = None,
                           nested: Optional[bool] = None, template: Optional[str] = None,
                           template_digest: Optional[str] = None, idle_seconds: Optional[int] = None, on_idle: Optional[str] = None, outbound: Optional[str] = None, snapshot: Optional[str] = None,
                           budget_micros: Optional[int] = None, seconds: Optional[int] = None, wait: bool = True, timeout: float = 60,
                           request_id: Optional[str] = None) -> Sandbox:
        """Await creation without blocking the event loop."""
        box = await asyncio.to_thread(self.create, name, size=size, seconds=seconds, budget_micros=budget_micros,
                                      idle_seconds=idle_seconds, on_idle=on_idle, outbound=outbound, snapshot=snapshot, nested=nested, template=template, template_digest=template_digest,
                                      wait=False, request_id=request_id)
        return await box.wait_async(timeout) if wait else box

    def run_batch(self, commands: Sequence[str], *, max_concurrency: int, seconds: int,
                  snapshot: Optional[str] = None, size: Optional[str] = None,
                  template: Optional[str] = None, template_digest: Optional[str] = None,
                  outbound: Optional[str] = None, timeout: float = 60) -> List[SandboxJob]:
        """Run one command per temporary sandbox, returning completed jobs in input order.

        Each worker finishes cleanup before creating another sandbox. Nonzero exits are
        results. An API or cleanup failure stops new submissions and joins active workers.
        The timeout applies separately to each start and command wait, in seconds.
        """
        if any(type(n) is not int or n <= 0 for n in (max_concurrency, seconds)):
            raise ValueError("max_concurrency and seconds must be positive integers")
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("timeout must be positive and finite")
        if isinstance(commands, (str, bytes)):
            raise ValueError("pass a sequence of commands")
        items = tuple(commands)
        if any(not isinstance(c, str) or not c.strip() for c in items):
            raise ValueError("commands must be non-empty strings")
        if not items:
            return []
        pending = iter(enumerate(items))
        lock = threading.Lock()
        stopped = threading.Event()
        results: Dict[int, SandboxJob] = {}

        def worker() -> None:
            while True:
                with lock:
                    item = next(pending, None) if not stopped.is_set() else None
                if item is None:
                    return
                index, command = item
                try:
                    box = self.create(snapshot=snapshot, size=size, seconds=seconds, outbound=outbound,
                                      template=template, template_digest=template_digest, wait=False)
                    try:
                        box = box.wait(timeout)
                        job = box.exec(command, timeout=timeout)
                    except BaseException:
                        stopped.set()
                        raise
                    finally:
                        self._cleanup_batch(box)
                    with lock:
                        results[index] = job
                except BaseException:
                    stopped.set()
                    raise

        width = min(max_concurrency, len(items))
        with ThreadPoolExecutor(max_workers=width) as pool:
            workers = [pool.submit(worker) for _ in range(width)]
            for task in workers:
                task.result()
        return [results[i] for i in range(len(items))]

    def _cleanup_batch(self, box: Sandbox) -> None:
        if box.phase == "queued":
            try:
                box.cancel()
                return
            except HeavenError as error:
                if error.status != 409:
                    raise
                # Dispatch won the race. Destroy only this accepted sandbox.
                box = self.ticket(box.ticket)
        if box.phase != "closed" or box.persistence:
            box.delete()

    def connect(self, sandbox: str) -> Sandbox:
        """Read a snapshot by name or stable ID."""
        return Sandbox(self, self._get(f"{_SANDBOXES}/{_segment(sandbox, 'Sandbox')}"))

    def ticket(self, ticket: str) -> Sandbox:
        """Reconnect to a lifecycle operation by its ticket."""
        return Sandbox(self, self._get(_TICKETS + _segment(ticket, "Ticket"), operation=ticket))

    def list(self) -> List[Sandbox]:
        """Read every sandbox in this project."""
        return [Sandbox(self, item) for item in self._get(_SANDBOXES)["sandboxes"]]

    def project(self) -> Dict[str, Any]:
        """Read the project, role and permitted actions selected by this key."""
        return self._client.request("GET", "/v1/project/").data

    def wallet(self) -> Dict[str, int]:
        """Read project balances in microdollars."""
        return self._get("/v1/project/wallet")


class Sandbox:
    """A status snapshot. Use as a context manager to delete this sandbox on exit.

    List entries expose an RFC 3339 creation time in `created_at`, or `None` if absent.
    `persistence` is `files` or `memory` for a saved sandbox, or `None`.
    """

    def __init__(self, api: Sandboxes, status: Dict[str, Any], expected: Optional[_Expected] = None):
        self._api = api
        self._expected = expected
        self.status = status
        self.id: str = status["sandbox"]
        self.created_at: Optional[str] = status.get("created_at")
        self.ticket: str = status.get("ticket", "")
        self.phase: str = status["phase"]
        self.persistence: Optional[str] = status.get("persistence")
        self.pending: bool = status.get("pending", False)

    def _path(self, *rest: str) -> str:
        return "/".join((_SANDBOXES, _segment(self.id, "Sandbox")) + rest)

    def wait(self, timeout: float = 60) -> Sandbox:
        """Poll this ticket without cancelling on timeout. The timeout is in seconds."""
        return _wait(self, timeout)

    async def wait_async(self, timeout: float = 60) -> Sandbox:
        """Await a new snapshot. Cancelling the await stops polling locally."""
        return await _wait_async(self, timeout)

    def _poll(self, remaining: float) -> Sandbox:
        data = self._api._get(_TICKETS + _segment(self.ticket, "Ticket"), remaining, operation=self.ticket)
        return Sandbox(self._api, data, self._expected)

    def _check(self) -> None:
        if self._expected is None:
            return
        phase, outcome, persistence = self._expected
        want = outcome or phase
        if persistence:
            want += f" with {persistence} persistence"
        if self.phase == phase and outcome in (None, self.status.get("outcome")):
            if persistence in (None, self.persistence):
                return
            reason = f"saved with {self.persistence or 'no'} persistence"
        else:
            reason = self.status.get("reason") or self.status.get("outcome") or self.phase
        raise SandboxFailed(self, f"Sandbox {self.id} did not reach {want} (ticket {self.ticket}): {reason}")

    def _change(self, action: str, expected: _Expected, wait: bool, timeout: float,
                request_id: Optional[str], **fields: Any) -> Sandbox:
        box = Sandbox(self._api, self._api._post(self._path(action), request_id, **fields), expected)
        return box.wait(timeout) if wait else box

    def cancel(self, *, request_id: Optional[str] = None) -> Sandbox:
        """Cancel this ticket while it is still queued."""
        path = _TICKETS + _segment(self.ticket, "Ticket") + "/cancel"
        return Sandbox(self._api, self._api._post(path, request_id))

    def stop(self, *, wait: bool = True, timeout: float = 60, request_id: Optional[str] = None) -> Sandbox:
        """Stop the sandbox and keep its files. The wait fails unless they were saved."""
        return self._change("stop", _STOPPED, wait, timeout, request_id)

    def wait_durable(self, timeout: float = 300) -> Sandbox:
        """Wait for this save ticket to have a verified backup. The source stays stopped."""
        if not self.ticket or not math.isfinite(timeout) or timeout < 0:
            raise ValueError("a save ticket and finite non-negative timeout are required")

        def waiting(box: Sandbox) -> bool:
            if box.ticket != self.ticket or box.id != self.id:
                raise SandboxFailed(box, "The save ticket changed while waiting for a backup")
            if box.pending:
                return True
            checkpoint = box.status.get("checkpoint")
            if (box.status.get("outcome") != "suspended" or box.persistence not in ("files", "memory")
                    or checkpoint not in ("local", "durable")):
                raise SandboxFailed(box, f"Cannot use checkpoint {checkpoint!r} for ticket {box.ticket}")
            return checkpoint == "local"

        return _wait(self, timeout, waiting=waiting)

    def snapshot(self, name: str, *, request_id: Optional[str] = None,
                 wait_for_durable: bool = False, timeout: float = 300) -> Dict[str, Any]:
        """Name this disk save, including any saved credentials. Optionally wait for verification."""
        source = self.wait_durable(timeout) if wait_for_durable else self
        return self._api._post(self._path("snapshots"), request_id, snapshot=name,
                               source_ticket=source.ticket or None)["snapshots"][0]

    def fork(self, *, name: Optional[str] = None, seconds: Optional[int] = None,
             wait: bool = True, timeout: float = 60, request_id: Optional[str] = None) -> Sandbox:
        """Start an independent copy of this stopped disk, including saved credentials."""
        return self._change("fork", _RUNNING, wait, timeout, request_id,
                            name=name, seconds=seconds, source_ticket=self.ticket or None)

    def start(self, *, size: Optional[str] = None, seconds: Optional[int] = None,
              wait: bool = True, timeout: float = 60, request_id: Optional[str] = None) -> Sandbox:
        """Start a stopped sandbox with the original size and an optional runtime."""
        return self._change("start", _RUNNING, wait, timeout, request_id, size=size, seconds=seconds)

    def suspend(self, *, wait: bool = True, timeout: float = 60, request_id: Optional[str] = None) -> Sandbox:
        """Suspend the sandbox with its memory. The wait fails unless memory was saved."""
        return self._change("suspend", _SUSPENDED, wait, timeout, request_id)

    def resume(self, *, size: Optional[str] = None, seconds: Optional[int] = None,
               wait: bool = True, timeout: float = 60, request_id: Optional[str] = None) -> Sandbox:
        """Resume a suspended sandbox with the original size and an optional runtime."""
        return self._change("resume", _RUNNING, wait, timeout, request_id, size=size, seconds=seconds)

    def delete(self, *, wait: bool = True, timeout: float = 60, request_id: Optional[str] = None) -> Sandbox:
        """Permanently delete the sandbox."""
        client = self._api._client
        data = client.request("DELETE", self._path(), request_id=request_id or client.new_request_id()).data
        box = Sandbox(self._api, data, _DESTROYED)
        return box.wait(timeout) if wait else box

    def destroy(self, *, wait: bool = True, timeout: float = 60, request_id: Optional[str] = None) -> Sandbox:
        """The same as `delete`."""
        return self.delete(wait=wait, timeout=timeout, request_id=request_id)

    def __enter__(self) -> Sandbox:
        return self

    def __exit__(self, *exc: Any) -> None:
        self.delete()

    async def __aenter__(self) -> Sandbox:
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await asyncio.to_thread(self.delete)

    def exec(self, command: str, *, wait: bool = True, timeout: float = 60,
             request_id: Optional[str] = None) -> SandboxJob:
        """Run a command. Use `wait=False` to take the job ID and reconnect later."""
        job = _segment(request_id or self._api._client.new_request_id(), "Job")
        data = self._api._post(self._path("exec"), job, command=command, job=job)
        result = SandboxJob(self, data)
        return result.wait(timeout) if wait else result

    async def exec_async(self, command: str, *, wait: bool = True, timeout: float = 60,
                         request_id: Optional[str] = None) -> SandboxJob:
        """Run a command without blocking the event loop."""
        job = await asyncio.to_thread(self.exec, command, wait=False, request_id=request_id)
        return await job.wait_async(timeout) if wait else job

    def result(self, job: str) -> SandboxJob:
        """Reconnect to a command by job ID without running it again."""
        return SandboxJob(self, self._api._get(self._path("jobs", _segment(job, "Job")), operation=job))

    def logs(self, job: str, offset: int = 0) -> Dict[str, Any]:
        """Read one chunk of bytes in `output`. Continue at `next` while `pending`."""
        path = self._path("jobs", _segment(job, "Job"), "logs")
        chunk = self._api._get(path, operation=job, offset=offset)
        chunk["output"] = base64.b64decode(chunk.get("output") or "", validate=True)
        return chunk

    def read_file(self, path: str) -> bytes:
        """Download the exact bytes at a guest path."""
        return self._api._get(self._path("files"), path=path)

    def write_file(self, path: str, data: bytes, *, request_id: Optional[str] = None) -> int:
        """Write bytes to a guest path. Return the byte count."""
        client = self._api._client
        return client.request("POST", self._path("files"), query={"path": path},
                              content=data, request_id=request_id or client.new_request_id()).data["bytes"]

    def transfer(self, step: Dict[str, Any], *, ticket: Optional[str] = None,
                 data: Optional[bytes] = None) -> Dict[str, Any]:
        """Send one transfer step. Keep the ticket from start. Chunks contain at most 512 KiB.
        Commit with the completed file's SHA-256 digest. Download data is returned as bytes.
        """
        if data is not None and len(data) > 512 * 1024:
            raise ValueError("Transfer chunk exceeds 512 KiB")
        chunk = base64.b64encode(data).decode("ascii") if data is not None else None
        result = self._api._post(self._path("transfer"), None, transfer=step, ticket=ticket, data=chunk)
        if "data" in result:
            result["data"] = base64.b64decode(result["data"], validate=True)
        return result

    def storage(self, save: Optional[str] = None) -> Dict[str, Any]:
        """Inspect a saved sandbox's retention, expiry and storage charges."""
        query = {} if save is None else {"save": save}
        return self._api._get(self._path("storage"), **query)

    def quote(self, seconds: int) -> Dict[str, Any]:
        """Quote a storage extension in seconds without applying it."""
        return self._api._post(self._path("storage", "quote"), None, seconds=seconds)

    def extend(self, quote: str, *, request_id: Optional[str] = None) -> Dict[str, Any]:
        """Apply a reviewed storage quote by ID."""
        return self._api._post(self._path("storage", "extend"), request_id, quote=quote)

    def preview(self, port: int, *, visibility: str = "private", expires_in: Optional[int] = None,
                request_id: Optional[str] = None) -> Dict[str, Any]:
        """Publish a private preview. Choose `link` with a lifetime in seconds or `public` to share."""
        return self._api._post(self._path("previews"), request_id, port=port,
                               visibility=visibility, expires_in=expires_in)

    def previews(self) -> List[Dict[str, Any]]:
        """List this sandbox's previews."""
        return self._api._get(self._path("previews"))["previews"]

    def withdraw(self, name: str, revision: int, *, request_id: Optional[str] = None) -> bool:
        """Withdraw a preview if its revision matches."""
        return self._api._post(self._path("previews", "withdraw"), request_id,
                               name=name, revision=revision)["withdrawn"]


class SandboxJob:
    """A command snapshot. Read nonzero exits through `exit_code`."""

    def __init__(self, box: Sandbox, data: Dict[str, Any]):
        self.sandbox = box
        self.job: str = data["job"]
        self.pending: bool = data.get("pending", False)
        self.exit_code: Optional[int] = data.get("exit_code")
        self.output: bytes = base64.b64decode(data.get("output") or "", validate=True)

    @property
    def text(self) -> str:
        """Combined output as UTF-8 with replacement for invalid bytes."""
        return self.output.decode("utf-8", errors="replace")

    def _chunk(self, offset: int) -> Dict[str, Any]:
        if not isinstance(offset, int) or offset < 0:
            raise ValueError("Offset must be a nonnegative byte count.")
        chunk = self.sandbox.logs(self.job, offset)
        if (chunk.get("next") != offset + len(chunk["output"]) or
                not isinstance(chunk.get("pending"), bool)):
            raise SandboxFailed(self, "Invalid job output position.")
        return chunk

    def stream(self, offset: int = 0) -> Iterator[bytes]:
        """Follow combined output from a byte offset. Closing the iterator leaves the job running."""
        while True:
            chunk = self._chunk(offset)
            if chunk["output"]:
                yield chunk["output"]
            if not chunk["pending"]:
                return
            offset = chunk["next"]
            time.sleep(0.25)

    async def stream_async(self, offset: int = 0) -> AsyncIterator[bytes]:
        """Follow output without blocking the event loop. Cancellation stops local reads."""
        while True:
            chunk = await asyncio.to_thread(self._chunk, offset)
            if chunk["output"]:
                yield chunk["output"]
            if not chunk["pending"]:
                return
            offset = chunk["next"]
            await asyncio.sleep(0.25)

    def wait(self, timeout: float = 60) -> SandboxJob:
        """Wait by job ID without running the command again. The timeout is in seconds."""
        return _wait(self, timeout)

    async def wait_async(self, timeout: float = 60) -> SandboxJob:
        """Await a new snapshot. Cancelling the await stops polling locally."""
        return await _wait_async(self, timeout)

    def _poll(self, remaining: float) -> SandboxJob:
        box = self.sandbox
        return SandboxJob(box, box._api._get(box._path("jobs", _segment(self.job, "Job")), remaining,
                                             operation=self.job))

    def _check(self) -> None:
        if self.exit_code is None:
            raise SandboxFailed(self, f"Job {self.job} ended without an exit code.")

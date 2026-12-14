"""Project sandboxes. A wait polls by ticket or job and never submits work."""
from __future__ import annotations

import asyncio
import base64
import time
from typing import TYPE_CHECKING, Any, Dict, List, Optional, TypeVar, Union

from .errors import HeavenError

if TYPE_CHECKING:
    from .client import Heaven

_PATH = "/v1/sandbox/"
_T = TypeVar("_T", "Sandbox", "SandboxJob")


class SandboxTimeout(TimeoutError):
    """The local wait expired. Resume waiting on `handle` or reconnect by ID."""

    def __init__(self, handle: Union[Sandbox, SandboxJob]):
        self.handle = handle
        key = handle.job if isinstance(handle, SandboxJob) else handle.ticket
        super().__init__(f"Still waiting for {key}. The server operation was left alone.")


def _wait(self: _T, timeout: float = 60) -> _T:
    """Poll for completion for up to `timeout` seconds. Return a fresh snapshot."""
    current = self
    end = time.monotonic() + timeout
    while current.pending:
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

    def _post(self, route: str, request_id: Optional[str], **fields: Any) -> Dict[str, Any]:
        body = {k: v for k, v in fields.items() if v is not None}
        return self._client.request("POST", _PATH + route, body=body,
                                    request_id=request_id or self._client.new_request_id()).data

    def _get(self, route: str, timeout: Optional[float] = None, **query: Any) -> Any:
        try:
            return self._client.request("GET", _PATH + route, query=query, timeout=timeout).data
        except HeavenError as error:
            # The GET may fail even though the earlier change was accepted.
            if error.operation_id is None:
                error.operation_id = query.get("ticket") or query.get("job")
            raise

    def create(self, name: Optional[str] = None, *, size: Optional[str] = None,
               seconds: Optional[int] = None, wait: bool = True, timeout: float = 60,
               request_id: Optional[str] = None) -> Sandbox:
        """Create and wait for running. Use `wait=False` to return immediately after acceptance."""
        data = self._post("create", request_id, name=name, size=size, seconds=seconds)
        box = Sandbox(self, data, "running")
        return box.wait(timeout) if wait else box

    async def create_async(self, name: Optional[str] = None, *, size: Optional[str] = None,
                           seconds: Optional[int] = None, wait: bool = True, timeout: float = 60,
                           request_id: Optional[str] = None) -> Sandbox:
        """Await creation without blocking the event loop."""
        box = await asyncio.to_thread(self.create, name, size=size, seconds=seconds,
                                      wait=False, request_id=request_id)
        return await box.wait_async(timeout) if wait else box

    def connect(self, sandbox: str) -> Sandbox:
        """Read a snapshot by name or stable ID."""
        return Sandbox(self, self._get("", sandbox=sandbox))

    def ticket(self, ticket: str) -> Sandbox:
        """Reconnect to a lifecycle operation by its ticket."""
        return Sandbox(self, self._get("", ticket=ticket))

    def list(self) -> List[Sandbox]:
        """Read every sandbox in this project."""
        return [Sandbox(self, item) for item in self._get("")["sandboxes"]]

    def project(self) -> Dict[str, Any]:
        """Read the project, role and permitted actions selected by this key."""
        return self._client.request("GET", "/v1/project/").data

    def wallet(self) -> Dict[str, int]:
        """Read project balances in microdollars."""
        return self._get("wallet")


class Sandbox:
    """A status snapshot. Use as a context manager to destroy this sandbox on exit.

    List entries expose an RFC 3339 creation time in `created_at`, or `None` if absent.
    """

    def __init__(self, api: Sandboxes, status: Dict[str, Any], expected: Optional[str] = None):
        self._api = api
        self._expected = expected
        self.status = status
        self.id: str = status["sandbox"]
        self.created_at: Optional[str] = status.get("created_at")
        self.ticket: str = status.get("ticket", "")
        self.phase: str = status["phase"]
        self.pending: bool = status.get("pending", False)

    def wait(self, timeout: float = 60) -> Sandbox:
        """Poll this ticket without cancelling on timeout. The timeout is in seconds."""
        return _wait(self, timeout)

    async def wait_async(self, timeout: float = 60) -> Sandbox:
        """Await a new snapshot. Cancelling the await stops polling locally."""
        return await _wait_async(self, timeout)

    def _poll(self, remaining: float) -> Sandbox:
        data = self._api._get("", remaining, ticket=self.ticket)
        return Sandbox(self._api, data, self._expected)

    def _check(self) -> None:
        if self._expected is None:
            return
        if self.phase == ("running" if self._expected == "running" else "closed"):
            if self.phase == "running" or self.status.get("outcome") == self._expected:
                return
        reason = self.status.get("reason") or self.status.get("outcome") or self.phase
        raise HeavenError(f"Sandbox {self.id} did not reach {self._expected}: {reason}",
                          kind="sandbox_failed", operation_id=self.ticket)

    def cancel(self, *, request_id: Optional[str] = None) -> Sandbox:
        """Explicitly request cancellation of this ticket."""
        return Sandbox(self._api, self._api._post("modify", request_id, action="cancel", ticket=self.ticket))

    def suspend(self, *, wait: bool = True, timeout: float = 60, request_id: Optional[str] = None) -> Sandbox:
        """Suspend the sandbox and keep its checkpoint."""
        box = Sandbox(self._api, self._api._post("modify", request_id, sandbox=self.id, action="suspend"), "suspended")
        return box.wait(timeout) if wait else box

    def resume(self, *, size: Optional[str] = None, seconds: Optional[int] = None,
               wait: bool = True, timeout: float = 60, request_id: Optional[str] = None) -> Sandbox:
        """Resume the sandbox with an optional new size and runtime."""
        data = self._api._post("modify", request_id, sandbox=self.id, action="resume", size=size, seconds=seconds)
        box = Sandbox(self._api, data, "running")
        return box.wait(timeout) if wait else box

    def destroy(self, *, wait: bool = True, timeout: float = 60, request_id: Optional[str] = None) -> Sandbox:
        """Permanently delete the sandbox."""
        box = Sandbox(self._api, self._api._post("delete", request_id, sandbox=self.id), "destroyed")
        return box.wait(timeout) if wait else box

    def __enter__(self) -> Sandbox:
        return self

    def __exit__(self, *exc: Any) -> None:
        self.destroy()

    async def __aenter__(self) -> Sandbox:
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await asyncio.to_thread(self.destroy)

    def exec(self, command: str, *, wait: bool = True, timeout: float = 60,
             request_id: Optional[str] = None) -> SandboxJob:
        """Run a command. Use `wait=False` to take the job ID and reconnect later."""
        request_id = request_id or self._api._client.new_request_id()
        data = self._api._post("exec", request_id, sandbox=self.id, command=command, job=request_id)
        job = SandboxJob(self, data)
        return job.wait(timeout) if wait else job

    async def exec_async(self, command: str, *, wait: bool = True, timeout: float = 60,
                         request_id: Optional[str] = None) -> SandboxJob:
        """Run a command without blocking the event loop."""
        job = await asyncio.to_thread(self.exec, command, wait=False, request_id=request_id)
        return await job.wait_async(timeout) if wait else job

    def result(self, job: str) -> SandboxJob:
        """Reconnect to a command by job ID without running it again."""
        return SandboxJob(self, self._api._get("result", sandbox=self.id, job=job))

    def logs(self, job: str, offset: int = 0) -> Dict[str, Any]:
        """Read one chunk of bytes in `output`. Continue at `next` while `pending`."""
        chunk = self._api._get("logs", sandbox=self.id, job=job, offset=offset)
        chunk["output"] = base64.b64decode(chunk.get("output") or "", validate=True)
        return chunk

    def read_file(self, path: str) -> bytes:
        """Download the exact bytes at a guest path."""
        return self._api._get("file", sandbox=self.id, path=path)

    def write_file(self, path: str, data: bytes, *, request_id: Optional[str] = None) -> int:
        """Write bytes to a guest path. Return the byte count."""
        client = self._api._client
        return client.request("POST", _PATH + "file", query={"sandbox": self.id, "path": path},
                              content=data, request_id=request_id or client.new_request_id()).data["bytes"]

    def storage(self, save: Optional[str] = None) -> Dict[str, Any]:
        """Inspect a saved sandbox's retention, expiry and storage charges."""
        query = {"sandbox": self.id}
        if save is not None:
            query["save"] = save
        return self._api._get("storage", **query)

    def quote(self, seconds: int) -> Dict[str, Any]:
        """Quote a storage extension in seconds without applying it."""
        return self._api._post("quote", None, sandbox=self.id, seconds=seconds)

    def extend(self, quote: str, *, request_id: Optional[str] = None) -> Dict[str, Any]:
        """Apply a reviewed storage quote by ID."""
        return self._api._post("extend", request_id, sandbox=self.id, quote=quote)

    def preview(self, port: int, *, visibility: str = "private", expires_in: Optional[int] = None,
                request_id: Optional[str] = None) -> Dict[str, Any]:
        """Publish a private preview. Choose `link` with a lifetime in seconds or `public` to share."""
        return self._api._post("preview", request_id, sandbox=self.id, port=port,
                               visibility=visibility, expires_in=expires_in)

    def previews(self) -> List[Dict[str, Any]]:
        """List this sandbox's previews."""
        return self._api._get("preview", sandbox=self.id)["previews"]

    def withdraw(self, name: str, revision: int, *, request_id: Optional[str] = None) -> bool:
        """Withdraw a preview if its revision matches."""
        return self._api._post("withdraw", request_id, sandbox=self.id, name=name, revision=revision)["withdrawn"]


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

    def wait(self, timeout: float = 60) -> SandboxJob:
        """Wait by job ID without running the command again. The timeout is in seconds."""
        return _wait(self, timeout)

    async def wait_async(self, timeout: float = 60) -> SandboxJob:
        """Await a new snapshot. Cancelling the await stops polling locally."""
        return await _wait_async(self, timeout)

    def _poll(self, remaining: float) -> SandboxJob:
        return SandboxJob(self.sandbox, self.sandbox._api._get(
            "result", remaining, sandbox=self.sandbox.id, job=self.job))

    def _check(self) -> None:
        if self.exit_code is None:
            raise HeavenError(f"Job {self.job} ended without an exit code.", kind="sandbox_failed", operation_id=self.job)

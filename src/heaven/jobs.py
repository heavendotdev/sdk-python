"""The commands of a sandbox: ``box.jobs``."""
from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, AsyncIterator, Callable, Coroutine, Iterator, List, Optional, Tuple

from . import _contract
from ._core import each, each_async
from .client import BLOCKING, NATIVE, block

if TYPE_CHECKING:
    from .async_sandboxes import AsyncSandboxJob
    from .sandboxes import SandboxJob


@dataclass(frozen=True)
class SandboxJobSummary:
    """A command in the list of a sandbox's commands. It does not say what
    was run. ``box.jobs.get(summary.id)`` reads its state and output."""

    #: The job ID.
    id: str
    #: When Heaven received the command, as an RFC 3339 time.
    submitted_at: str
    #: Heaven no longer keeps its output, so ``get`` raises ``not_found``.
    expired: bool


class _Jobs:
    def __init__(self, box: Any):
        self._box = box

    def _pages(self, io: Any) -> Callable[[Optional[str]], Coroutine[Any, Any, Tuple[List[SandboxJobSummary], Optional[str]]]]:
        async def page(cursor: Optional[str]) -> Tuple[List[SandboxJobSummary], Optional[str]]:
            ask = _contract.jobs_request(self._box.id, limit=_contract.MAX_PAGE, cursor=cursor)
            reply: _contract.JobPage = await self._box._api._get(io, ask)
            return ([SandboxJobSummary(job["job"], job["submitted_at"], job["expired"]) for job in reply["jobs"]],
                    reply.get("next_cursor"))

        return page

    async def _get(self, io: Any, job_id: str, after: Optional[str]) -> Any:
        return await self._box._api._reattach(io, {"sandbox": self._box.id, "job": job_id, "after": after}, self._box)


class SandboxJobs(_Jobs):
    """Finds the commands of a sandbox again. Use ``box.jobs``. Nothing here
    runs a command."""

    def list(self) -> Iterator[SandboxJobSummary]:
        """The sandbox's commands of the last 90 days, newest first, also
        when it is stopped or paused. The next page is only read once you get
        to it::

            for summary in box.jobs.list():
                print(summary.id, summary.submitted_at)

        A key needs the ``logs`` permission."""
        return each(self._pages(BLOCKING))

    def get(self, job_id: str, *, after: Optional[str] = None) -> SandboxJob:
        """Read a command by its job ID, to wait for it or to go on with its
        output. This never runs it again::

            job = box.jobs.get(job_id, after=saved)
            for chunk in job.stream():
                print(chunk.stdout, end="")

        ``after`` is the ``next`` of the last output that you are done with,
        and ``stream`` goes on from there by itself. Without it a stream
        begins at the start."""
        job: SandboxJob = block(self._get(BLOCKING, job_id, after))
        return job


class AsyncSandboxJobs(_Jobs):
    """:class:`SandboxJobs` for an event loop."""

    def list(self) -> AsyncIterator[SandboxJobSummary]:
        """The sandbox's commands of the last 90 days, newest first. The next
        page is only read once you get to it. Use it with ``async for``. A key
        needs the ``logs`` permission."""
        return each_async(self._pages(NATIVE))

    async def get(self, job_id: str, *, after: Optional[str] = None) -> AsyncSandboxJob:
        """Read a command by its job ID, to wait for it or to go on with its
        output. This never runs it again. ``after`` is the ``next`` of the
        last output that you are done with, and ``stream`` goes on from there
        by itself."""
        job: AsyncSandboxJob = await self._get(NATIVE, job_id, after)
        return job

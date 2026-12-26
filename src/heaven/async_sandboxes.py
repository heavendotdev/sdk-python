"""The project's sandboxes, for an event loop.

Every method has the name, options and rules of its blocking twin in
sandboxes.py, which describes them in full. tests/test_async.py checks that
the two stay alike."""
from __future__ import annotations

import asyncio
import os
from typing import (TYPE_CHECKING, Any, AsyncIterator, Callable, Dict, List, Mapping, Optional, Sequence, Tuple, Union)

from . import _contract, _folder, _wire
from ._core import (WAIT, ApiCore, BoxCore, JobCore, SandboxCopy, SandboxOptions, batch, batch_error, each_async)
from .client import NATIVE, outlast
from .errors import HeavenError
from .files import AsyncSandboxFiles
from .jobs import AsyncSandboxJobs

if TYPE_CHECKING:
    from typing_extensions import Unpack

    from .async_client import AsyncHeaven


class AsyncSandboxes(ApiCore):
    """:class:`Sandboxes` for an event loop. Use ``client.sandboxes``."""

    def __init__(self, client: AsyncHeaven):
        super().__init__(client)

    async def create(self, name: Optional[str] = None, *, size: Optional[str] = None, nested: Optional[bool] = None,
                     stop_after_seconds: Optional[int] = None, idle_timeout_seconds: Optional[int] = None,
                     labels: Optional[Mapping[str, str]] = None, budget_micros: Optional[int] = None,
                     outbound: Optional[str] = None, snapshot: Optional[str] = None, template: Optional[str] = None,
                     template_digest: Optional[str] = None, queue_timeout_seconds: Optional[int] = None, wait: bool = True,
                     timeout: Optional[float] = WAIT, idempotency_key: Optional[str] = None) -> AsyncSandbox:
        """Create a sandbox and wait until it runs. One that does not start in
        time, or whose task is cancelled, is deleted. If it is not certain
        that none is left, the error has the code ``cleanup_failed``. One
        that was used since an earlier request with the same
        ``idempotency_key`` is never deleted.
        ``async with await api.create() as box`` also deletes it at the end.
        :meth:`Sandboxes.create` describes the options."""
        ask = _wire.create_request(name, size=size, nested=nested, stop_after_seconds=stop_after_seconds,
                                   idle_timeout_seconds=idle_timeout_seconds, labels=labels, budget_micros=budget_micros,
                                   outbound=outbound, snapshot=snapshot, template=template, template_digest=template_digest,
                                   queue_timeout_seconds=queue_timeout_seconds)
        return await self._create(NATIVE, ask, wait, timeout, idempotency_key)

    async def get_or_create(self, name: str, **options: Unpack[SandboxOptions]) -> Tuple[AsyncSandbox, bool]:
        """The sandbox with this name, and whether this call made it. The
        options of :meth:`create` only count for a new one. One that exists
        stays as it is, in whatever state it is.

        Unlike ``create`` this never deletes it, also when it does not start
        in time or the task is cancelled, because others can find it by its
        name. It can then still run and cost money. Calling this again finds
        it."""
        return await self._get_or_create(NATIVE, name, **options)

    async def run_batch(self, commands: Sequence[str], *, max_concurrency: int, timeout: Optional[float] = None,
                        **options: Any) -> List[AsyncSandboxJob]:
        """Run each command in its own sandbox and return the results in the
        same order. It takes the options of :meth:`create` except
        ``idempotency_key``, because each command needs a new sandbox that it
        shares with none. An error starts no more sandboxes and is raised
        once the running ones are deleted.
        Cancelling it ends them at once. If one cannot be deleted, the error
        has the code ``cleanup_failed``, and ``details["sandboxes"]`` has the
        IDs of all that are left."""
        items = batch(commands, max_concurrency, options)
        pending = iter(enumerate(items))
        results: Dict[int, AsyncSandboxJob] = {}
        failed: List[BaseException] = []

        async def run_next() -> None:
            for index, command in pending:
                try:
                    async with await self.create(timeout=WAIT if timeout is None else timeout, **options) as box:
                        results[index] = await box.exec(command, timeout=timeout)
                except BaseException as error:
                    failed.append(error)
                if failed:
                    return

        tasks = [asyncio.ensure_future(run_next()) for _ in range(min(max_concurrency, len(items)))]
        try:
            await asyncio.gather(*tasks)
        except asyncio.CancelledError:
            for task in tasks:
                task.cancel()
            # Each has a limit of its own, and says when a sandbox is left.
            await outlast(asyncio.gather(*tasks, return_exceptions=True))
            error = batch_error(failed) if failed else None
            if isinstance(error, HeavenError) and error.code == "cleanup_failed":
                raise error
            raise
        if failed:
            raise batch_error(failed)
        return [results[i] for i in range(len(items))]

    async def get(self, sandbox: str) -> AsyncSandbox:
        """Read a sandbox by its ID or name."""
        return await self._get_box(NATIVE, sandbox)

    async def get_run(self, run: str) -> AsyncSandbox:
        """Read one run of a sandbox, such as one that you started before
        your program restarted."""
        return await self._get_run(NATIVE, run)

    async def reattach(self, reference: Mapping[str, Any]) -> AsyncSandboxJob:
        """Find a command again by what its ``reference`` gave, from any
        program or SDK. This never runs it again. A stream goes on after the
        reference's ``after``.

        This reads only the command, so a key needs the ``result`` permission
        and not ``status``. The job has a ``sandbox_id`` and no ``sandbox``.
        ``await api.get(job.sandbox_id)`` reads that."""
        return await self._reattach(NATIVE, reference)

    async def list(self, *, state: Union[str, Sequence[str], None] = None,
                   labels: Optional[Mapping[str, str]] = None) -> List[AsyncSandbox]:
        """Read the project's sandboxes, newest first. Choose one or more
        states, or labels that all have to match."""
        return [box async for box in self.iterate(state=state, labels=labels)]

    def iterate(self, *, state: Union[str, Sequence[str], None] = None,
                labels: Optional[Mapping[str, str]] = None) -> AsyncIterator[AsyncSandbox]:
        """:meth:`list`, but the next page is only read once you get to it.
        Use it with ``async for``."""
        return each_async(self._pages(NATIVE, state, labels))

    async def project(self) -> Dict[str, Any]:
        """Read the project and what this key may do in it (``actions``)."""
        return await self._get(NATIVE, _contract.project_info_request())

    async def wallet(self) -> Dict[str, Optional[int]]:
        """Read the project's credit, in millionths of a US dollar.
        ``cap_micros`` is ``None`` without a spending cap."""
        return await self._get(NATIVE, _contract.wallet_request())

    async def snapshots(self) -> List[Dict[str, Any]]:
        """List the project's snapshots."""
        return await self._snapshots(NATIVE)

    async def delete_snapshot(self, name: str, *, idempotency_key: Optional[str] = None) -> Dict[str, Any]:
        """Delete a snapshot. Sandboxes that started from it keep their
        disks. Its name cannot be used again."""
        return await self._delete_snapshot(NATIVE, name, idempotency_key)


class AsyncSandbox(BoxCore):
    """:class:`Sandbox` for an event loop, with the same attributes. Use it
    in an ``async with`` block to delete it at the end."""

    @property
    def fs(self) -> AsyncSandboxFiles:
        """Read, write, copy and look at files without a command."""
        return AsyncSandboxFiles(self)

    @property
    def jobs(self) -> AsyncSandboxJobs:
        """List the commands of this sandbox and find one again."""
        return AsyncSandboxJobs(self)

    async def wait(self, timeout: Optional[float] = WAIT) -> AsyncSandbox:
        """Wait until the change that returned this sandbox is done. Raises
        :class:`SandboxFailed` if it ended in another way, and
        :class:`SandboxTimeout` after ``timeout`` seconds. Neither stops the
        work, and nor does cancelling the task."""
        return await self._wait(NATIVE, timeout)

    async def start(self, *, discard_memory: Optional[bool] = None, idle_timeout_seconds: Optional[int] = None,
                    stop_after_seconds: Optional[int] = None, queue_timeout_seconds: Optional[int] = None,
                    wait: bool = True, timeout: Optional[float] = WAIT,
                    idempotency_key: Optional[str] = None) -> AsyncSandbox:
        """Start a stopped sandbox from its files. A paused one needs
        ``discard_memory=True``, which loses its programs."""
        return await self._change(NATIVE, "start", wait, timeout, idempotency_key, discard_memory=discard_memory,
                                  idle_timeout_seconds=idle_timeout_seconds, stop_after_seconds=stop_after_seconds,
                                  queue_timeout_seconds=queue_timeout_seconds)

    async def stop(self, *, wait: bool = True, timeout: Optional[float] = WAIT,
                   idempotency_key: Optional[str] = None) -> AsyncSandbox:
        """Stop the sandbox and keep its files. Its programs end, and so
        does the charge."""
        return await self._change(NATIVE, "stop", wait, timeout, idempotency_key)

    async def pause(self, *, wait: bool = True, timeout: Optional[float] = WAIT,
                    idempotency_key: Optional[str] = None) -> AsyncSandbox:
        """Keep the sandbox's memory, programs and files, and end the
        charge. A nested sandbox can only stop."""
        return await self._change(NATIVE, "pause", wait, timeout, idempotency_key)

    async def resume(self, *, idle_timeout_seconds: Optional[int] = None, stop_after_seconds: Optional[int] = None,
                     queue_timeout_seconds: Optional[int] = None, wait: bool = True, timeout: Optional[float] = WAIT,
                     idempotency_key: Optional[str] = None) -> AsyncSandbox:
        """Continue a paused sandbox where it left off."""
        return await self._change(NATIVE, "resume", wait, timeout, idempotency_key,
                                  idle_timeout_seconds=idle_timeout_seconds, stop_after_seconds=stop_after_seconds,
                                  queue_timeout_seconds=queue_timeout_seconds)

    async def update(self, *, idle_timeout_seconds: Optional[int] = None, stop_after_seconds: Optional[int] = None,
                     labels: Optional[Mapping[str, str]] = None, idempotency_key: Optional[str] = None) -> AsyncSandbox:
        """Change this sandbox's labels, or when it pauses or stops by itself,
        at any time. What you leave out stays as it is, and 0 is never. A
        value in ``labels`` sets that label, and ``""`` removes it."""
        return await self._update(NATIVE, idempotency_key, idle_timeout_seconds=idle_timeout_seconds,
                                  stop_after_seconds=stop_after_seconds, labels=labels)

    async def fork(self, name: Optional[str] = None, *, labels: Optional[Mapping[str, str]] = None,
                   copy_labels: bool = False, idle_timeout_seconds: Optional[int] = None,
                   stop_after_seconds: Optional[int] = None, queue_timeout_seconds: Optional[int] = None, wait: bool = True,
                   timeout: Optional[float] = WAIT, idempotency_key: Optional[str] = None) -> AsyncSandbox:
        """Start a new sandbox from the files of this stopped one, including
        any credentials on its disk. Like ``create``, it leaves nothing
        behind when it fails or is cancelled. :meth:`Sandbox.fork` describes
        the labels."""
        return await self._fork(NATIVE, wait, timeout, idempotency_key, name=name,
                                labels=labels, copy_labels=True if copy_labels else None,
                                idle_timeout_seconds=idle_timeout_seconds,
                                stop_after_seconds=stop_after_seconds, queue_timeout_seconds=queue_timeout_seconds)

    async def cancel(self, *, idempotency_key: Optional[str] = None) -> AsyncSandbox:
        """Cancel this start while it is queued. A sandbox with a save keeps
        it."""
        return await self._cancel(NATIVE, idempotency_key)

    async def delete(self, *, wait: bool = True, timeout: Optional[float] = WAIT,
                     idempotency_key: Optional[str] = None) -> AsyncSandbox:
        """Delete the sandbox with its files, memory and command output.
        This cannot be undone."""
        return await self._delete(NATIVE, wait, timeout, idempotency_key)

    async def __aenter__(self) -> AsyncSandbox:
        return self

    async def __aexit__(self, kind: Any, error: Optional[BaseException], trace: Any) -> None:
        await self._leave(NATIVE, error)

    async def snapshot(self, name: str, *, timeout: float = WAIT, idempotency_key: Optional[str] = None) -> Dict[str, Any]:
        """Give the disk of this stopped or paused sandbox a name, to start
        new sandboxes from. It includes any credentials on the disk."""
        return await self._snapshot(NATIVE, name, timeout, idempotency_key)

    async def exec(self, command: str, *, cwd: Optional[str] = None, env: Optional[Mapping[str, str]] = None,
                   stdin: Union[str, bytes, None] = None, stdin_open: bool = False,
                   stdin_timeout_seconds: Optional[int] = None, execution_timeout_seconds: Optional[int] = None,
                   on_stdout: Optional[Callable[[str], Any]] = None, on_stderr: Optional[Callable[[str], Any]] = None,
                   wait: bool = True, timeout: Optional[float] = None,
                   idempotency_key: Optional[str] = None) -> AsyncSandboxJob:
        """Run a bash command as root and wait until it ends. Its exit code
        is in the result, whatever it is. ``on_stdout`` and ``on_stderr`` can
        be coroutine functions. :meth:`Sandbox.exec` describes the options.

        ``timeout`` only ends the wait. ``cancel`` on the job ends the
        command, and so does Heaven after ``execution_timeout_seconds``. Its
        ``state`` is then ``cancelled``, also when its exit code is 0. Set
        ``wait=False`` to get the job as soon as the command has started.

        Cancelling the task only ends the wait too, once Heaven has accepted
        the command. Before that nobody would know the job, so the command is
        cancelled as well. If that fails, the error has the code
        ``cleanup_failed`` and the ``job``. With an ``idempotency_key`` the
        command always goes on. The key is its job ID, so ``result(key)``
        finds it."""
        return await self._exec(NATIVE, command, cwd=cwd, env=env, stdin=stdin, stdin_open=stdin_open,
                                stdin_timeout_seconds=stdin_timeout_seconds,
                                execution_timeout_seconds=execution_timeout_seconds, on_stdout=on_stdout, on_stderr=on_stderr,
                                wait=wait, timeout=timeout, idempotency_key=idempotency_key)

    async def exec_argv(self, argv: Sequence[str], *, cwd: Optional[str] = None, env: Optional[Mapping[str, str]] = None,
                        stdin: Union[str, bytes, None] = None, stdin_open: bool = False,
                        stdin_timeout_seconds: Optional[int] = None, execution_timeout_seconds: Optional[int] = None,
                        on_stdout: Optional[Callable[[str], Any]] = None, on_stderr: Optional[Callable[[str], Any]] = None,
                        wait: bool = True, timeout: Optional[float] = None,
                        idempotency_key: Optional[str] = None) -> AsyncSandboxJob:
        """Run a program with exactly these arguments. Bash finds the
        program and reads nothing in them. It takes the options of
        :meth:`exec`."""
        return await self.exec(_wire.command_line(argv), cwd=cwd, env=env, stdin=stdin, stdin_open=stdin_open,
                               stdin_timeout_seconds=stdin_timeout_seconds, execution_timeout_seconds=execution_timeout_seconds,
                               on_stdout=on_stdout, on_stderr=on_stderr, wait=wait, timeout=timeout,
                               idempotency_key=idempotency_key)

    async def result(self, job: str) -> AsyncSandboxJob:
        """Read a command by its job ID. This never runs it again."""
        return await self._result(NATIVE, job)

    async def logs(self, job: str, after: Optional[str] = None) -> AsyncSandboxJob:
        """Read only what a command printed after ``after``, which is the
        ``next`` of an earlier read. ``stream`` on the job reads it all."""
        return await self._logs(NATIVE, job, after)

    async def upload(self, local: Union[str, os.PathLike[str]], remote: str) -> SandboxCopy:
        """Copy a file or a whole folder into the sandbox, of any size. The
        event loop sends it, and one thread reads the local disk. Cancelling
        it changes nothing in the sandbox, unless the files are already being
        put in place. Then it waits a few seconds for them to be, and if the
        sandbox does not say so, the error has ``outcome_unknown`` set.
        :meth:`Sandbox.upload` says
        more."""
        return await _folder.upload_async(self._api._client, self.id, os.fspath(local), remote)

    async def download(self, remote: str, local: Union[str, os.PathLike[str]]) -> SandboxCopy:
        """Copy a file or a whole folder out of the sandbox, of any size.
        Nothing changes here until all of it has arrived, and nothing is
        ever written outside ``local``. Cancelling it while the files are
        being put in place waits until all of them are.
        :meth:`Sandbox.download` says more."""
        return await _folder.download_async(self._api._client, self.id, remote, os.fspath(local))

    async def read_file(self, path: str) -> bytes:
        """Read a file of up to 1 MiB."""
        return await self._read_file(NATIVE, path)

    async def write_file(self, path: str, data: Union[str, bytes], *, idempotency_key: Optional[str] = None) -> int:
        """Write a file of up to 1 MiB and return its size in bytes. Its
        folder must exist. :meth:`upload` copies larger ones."""
        return await self._write_file(NATIVE, path, data, idempotency_key)

    async def transfer(self, step: Dict[str, Any], *, run: Optional[str] = None,
                       data: Optional[bytes] = None) -> Dict[str, Any]:
        """Send one step of a transfer yourself. :meth:`upload` and
        :meth:`download` do all of them for you."""
        return await self._transfer(NATIVE, step, run, data)

    async def storage(self) -> Dict[str, Any]:
        """Read the size and time of the sandbox's save."""
        return await self._storage(NATIVE)

    async def preview(self, port: int, *, visibility: str = "private", expires_in_seconds: Optional[int] = None,
                      idempotency_key: Optional[str] = None) -> Dict[str, Any]:
        """Get a web address for a port. An app on 0.0.0.0 is always
        reached. One on localhost only is reached only by project members
        signed in to a private preview, where the sandbox supports it, never
        by a program.

        ``url`` is for a browser. A program opens ``origin`` with the headers
        from ``client.preview_headers()``."""
        return await self._preview(NATIVE, idempotency_key, port=port, visibility=visibility,
                                   expires_in_seconds=expires_in_seconds)

    async def previews(self) -> List[Dict[str, Any]]:
        """List the sandbox's web previews."""
        return await self._previews(NATIVE)

    async def withdraw(self, name: str, revision: int, *, idempotency_key: Optional[str] = None) -> bool:
        """Close a web preview, if ``revision`` is still its current one."""
        return await self._withdraw(NATIVE, name, revision, idempotency_key)


class AsyncSandboxJob(JobCore):
    """:class:`SandboxJob` for an event loop, with the same attributes."""

    #: The sandbox it runs in, as you had it when you ran or read the command.
    #: A command from ``reattach`` has none, so this raises AttributeError.
    sandbox: AsyncSandbox

    async def wait(self, timeout: Optional[float] = None) -> AsyncSandboxJob:
        """Wait until the command ends. ``timeout``, in seconds, and
        cancelling the task only end the wait."""
        return await self._wait(NATIVE, timeout)

    def stream(self, after: Optional[str] = None) -> AsyncIterator[AsyncSandboxJob]:
        """Follow the output as the command writes it, until it ends. Each
        item holds only what is new::

            job = await box.exec("pytest", wait=False)
            async for chunk in job.stream():
                print(chunk.stdout + chunk.stderr, end="")

        Pass the ``next`` of an earlier read to go on from there. A command
        from ``reattach`` goes on after its reference's ``after`` by
        itself."""
        return self._stream(NATIVE, after)

    async def write_stdin(self, data: Union[str, bytes], *, offset: Optional[int] = None,
                          timeout: Optional[float] = None) -> int:
        """Send a command that was started with ``stdin_open=True`` more
        input, and wait until it has taken all of it. When this raises or is
        cancelled, call it again with the same data: the command gets
        nothing twice. Until then other data and ``close_stdin`` are refused
        with the code ``stdin_conflict``. The result is the position after
        ``data``, in bytes.
        :meth:`SandboxJob.write_stdin` says when you need ``offset``."""
        return await self._write_stdin(NATIVE, data, offset, timeout)

    async def stdin_offset(self, *, timeout: Optional[float] = None) -> int:
        """How many bytes of input the command has. Asking also says that you
        are still there, for ``stdin_timeout_seconds``."""
        return await self._stdin_offset(NATIVE, timeout)

    async def close_stdin(self, *, offset: Optional[int] = None, timeout: Optional[float] = WAIT) -> None:
        """End the command's input, so it reads the end of the file, and wait
        until that is done. Closing it again does nothing. ``offset`` says how
        long the whole input is, for a command that has some from another
        program."""
        await self._close_stdin(NATIVE, offset, timeout)

    async def cancel(self, *, force: bool = False, wait: bool = True, timeout: Optional[float] = WAIT) -> AsyncSandboxJob:
        """End the command and everything it started, and wait until it has
        ended. What is left after 10 seconds is killed, or at once with
        ``force=True``."""
        return await self._cancel(NATIVE, force, wait, timeout)


AsyncSandboxes._box, AsyncSandboxes._job = AsyncSandbox, AsyncSandboxJob

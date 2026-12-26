"""The project's sandboxes, for code that blocks while it waits."""
from __future__ import annotations

import asyncio
import os
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, AsyncIterator, Callable, Dict, Iterator, List, Mapping, Optional, Sequence, Tuple, Union

from . import _contract, _folder, _wire
from ._core import (WAIT, ApiCore, BoxCore, Follow, JobCore, SandboxCopy, SandboxFailed, SandboxJobReference, SandboxOptions,
                    SandboxReason, SandboxTimeout, batch, batch_error, each)
from .client import BLOCKING, THREADS, block
from .files import SandboxFiles
from .jobs import SandboxJobs

if TYPE_CHECKING:
    from typing_extensions import Unpack

    from .client import Heaven

__all__ = ["Sandbox", "SandboxCopy", "SandboxFailed", "SandboxJob", "SandboxJobReference", "SandboxOptions", "SandboxReason",
           "SandboxTimeout", "Sandboxes"]


class Sandboxes(ApiCore):
    """The sandboxes of the project that the key belongs to. Use
    ``client.sandboxes``."""

    def __init__(self, client: Heaven):
        super().__init__(client)

    def create(self, name: Optional[str] = None, *, size: Optional[str] = None, nested: Optional[bool] = None,
               stop_after_seconds: Optional[int] = None, idle_timeout_seconds: Optional[int] = None,
               labels: Optional[Mapping[str, str]] = None, budget_micros: Optional[int] = None,
               outbound: Optional[str] = None, snapshot: Optional[str] = None, template: Optional[str] = None,
               template_digest: Optional[str] = None, queue_timeout_seconds: Optional[int] = None, wait: bool = True,
               timeout: Optional[float] = WAIT, idempotency_key: Optional[str] = None) -> Sandbox:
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

        ``queue_timeout_seconds``, 1 to 86400, is how long Heaven may keep
        the start waiting for room. Then the start ends with the reason
        ``queue_expired``, nothing is charged and this raises
        :class:`SandboxFailed`. Without it, Heaven waits up to 24 hours, as
        before. ``status["queue_expires_at"]`` says until when. ``timeout``
        is only how long this call waits, and when it ends first this
        raises :class:`SandboxTimeout`.

        An ``idempotency_key`` belongs to this one operation. Sending the
        same request with it again gets the same sandbox. One that has run
        since can hold work, so it is never deleted here, and the error says
        so. One that still waits for its first start is deleted as usual. So
        two programs must not use a key at the same time, or one can delete
        the sandbox that the other waits for. :meth:`get_or_create` is for a
        sandbox that is shared.
        """
        ask = _wire.create_request(name, size=size, nested=nested, stop_after_seconds=stop_after_seconds,
                                   idle_timeout_seconds=idle_timeout_seconds, labels=labels, budget_micros=budget_micros,
                                   outbound=outbound, snapshot=snapshot, template=template, template_digest=template_digest,
                                   queue_timeout_seconds=queue_timeout_seconds)
        return block(self._create(BLOCKING, ask, wait, timeout, idempotency_key))

    async def create_async(self, name: Optional[str] = None, *, wait: bool = True, timeout: Optional[float] = WAIT,
                           **options: Any) -> Sandbox:
        """:meth:`create` without blocking the event loop. It takes the same
        options. Each request takes a thread. :class:`AsyncHeaven` needs
        none."""
        key = options.pop("idempotency_key", None)
        return await self._create(THREADS, _wire.create_request(name, **options), wait, timeout, key)

    def get_or_create(self, name: str, **options: Unpack[SandboxOptions]) -> Tuple[Sandbox, bool]:
        """The sandbox with this name, and whether this call made it::

            box, created = api.get_or_create("web", size="small")

        It takes the options of :meth:`create`, which only count for a new
        one. One that exists stays as it is, in whatever state it is: look at
        ``state``, and wait for it, start it or resume it yourself. Pass a
        name. The ID of a sandbox is refused with ``invalid_request``.

        Others can find the sandbox by its name as soon as it exists, so
        unlike ``create`` this never deletes it, also when it does not start
        in time or the wait fails. It can then still run and cost money. The
        error has it as ``handle`` or its ID as ``sandbox``, and calling this
        again finds it."""
        return block(self._get_or_create(BLOCKING, name, **options))

    def run_batch(self, commands: Sequence[str], *, max_concurrency: int, timeout: Optional[float] = None,
                  **options: Any) -> List[SandboxJob]:
        """Run each command in its own sandbox and return the results in the
        same order. It takes the options of :meth:`create` except
        ``idempotency_key``, because each command needs a new sandbox that it
        shares with none.

        A command that exits with an error is a result. Any other error
        starts no more sandboxes and is raised once the running ones are
        deleted. If one cannot be deleted, the error has the code
        ``cleanup_failed`` instead, and ``details["sandboxes"]`` has the IDs
        of all that are left. ``timeout`` applies to each command, and to
        each start instead of the usual 5 minutes.
        """
        items = batch(commands, max_concurrency, options)
        if not items:
            return []
        pending = iter(enumerate(items))
        lock = threading.Lock()
        stopped = threading.Event()
        results: Dict[int, SandboxJob] = {}
        failed: List[BaseException] = []

        def worker() -> None:
            while not stopped.is_set():
                with lock:
                    index, command = next(pending, (None, ""))
                if index is None:
                    return
                try:
                    with self.create(timeout=WAIT if timeout is None else timeout, **options) as box:
                        results[index] = box.exec(command, timeout=timeout)
                except BaseException as error:
                    failed.append(error)
                    stopped.set()

        with ThreadPoolExecutor(max_workers=min(max_concurrency, len(items))) as pool:
            for task in [pool.submit(worker) for _ in range(min(max_concurrency, len(items)))]:
                task.result()
        if failed:
            raise batch_error(failed)
        return [results[i] for i in range(len(items))]

    def get(self, sandbox: str) -> Sandbox:
        """Read a sandbox by its ID or name."""
        return block(self._get_box(BLOCKING, sandbox))

    def get_run(self, run: str) -> Sandbox:
        """Read one run of a sandbox, such as one that you started before
        your program restarted."""
        return block(self._get_run(BLOCKING, run))

    def reattach(self, reference: Mapping[str, Any]) -> SandboxJob:
        """Find a command again by what its ``reference`` gave, from any
        program or SDK. This never runs it again::

            saved = json.dumps(job.reference(after=chunk.next))
            job = api.reattach(json.loads(saved))
            for chunk in job.stream():
                print(chunk.stdout, end="")

        A stream goes on after the reference's ``after``.

        This reads only the command, so a key needs the ``result`` permission
        and not ``status``. The job has a ``sandbox_id`` and no ``sandbox``.
        ``api.get(job.sandbox_id)`` reads that."""
        return block(self._reattach(BLOCKING, reference))

    def list(self, *, state: Union[str, Sequence[str], None] = None,
             labels: Optional[Mapping[str, str]] = None) -> List[Sandbox]:
        """Read the project's sandboxes, newest first. Choose one or more
        states, or labels that all have to match. Deleted sandboxes are only
        listed when you ask for that state."""
        return [*self.iterate(state=state, labels=labels)]

    def iterate(self, *, state: Union[str, Sequence[str], None] = None,
                labels: Optional[Mapping[str, str]] = None) -> Iterator[Sandbox]:
        """:meth:`list`, but the next page is only read once you get to it."""
        return each(self._pages(BLOCKING, state, labels))

    def project(self) -> Dict[str, Any]:
        """Read the project and what this key may do in it (``actions``)."""
        return block(self._get(BLOCKING, _contract.project_info_request()))

    def wallet(self) -> Dict[str, Optional[int]]:
        """Read the project's credit, in millionths of a US dollar.
        ``cap_micros`` is ``None`` without a spending cap."""
        return block(self._get(BLOCKING, _contract.wallet_request()))

    def snapshots(self) -> List[Dict[str, Any]]:
        """List the project's snapshots."""
        return block(self._snapshots(BLOCKING))

    def delete_snapshot(self, name: str, *, idempotency_key: Optional[str] = None) -> Dict[str, Any]:
        """Delete a snapshot. Sandboxes that started from it keep their
        disks. Its name cannot be used again."""
        return block(self._delete_snapshot(BLOCKING, name, idempotency_key))


class Sandbox(BoxCore):
    """A sandbox as it was when it was read. Every change returns a new one.
    Use it in a ``with`` block to delete it at the end. If that fails, the
    error has the code ``cleanup_failed`` and the ID as ``sandbox``.

    Attributes:
        id: the ID, which never changes. A deleted sandbox's name can be
            used again.
        name: its name.
        state: ``queued``, ``starting``, ``running``, ``pausing``,
            ``stopping``, ``deleting``, ``paused``, ``stopped``, ``deleted``
            or ``failed``.
        reason: why it is in this state, if you did not ask for that.
        run: the current or last run. Each create, start, resume or fork
            begins a new one. ``None`` if you looked the sandbox up before it
            had one, and ``wait`` then finds it.
        labels: its labels.
        created_at: an RFC 3339 time.
        restarted_at: when it last restarted from the inside during its
            current or last run, for example with ``reboot``, as an RFC
            3339 time. The programs it ran before then have ended, and its
            files, its run and its charge go on. ``None`` if it has not,
            after a start or resume began a new run, and from a Heaven that
            does not say.
        status: the whole answer of the API as a dict, with the price, the
            times and the size.
    """

    @property
    def fs(self) -> SandboxFiles:
        """Read, write, copy and look at files without a command."""
        return SandboxFiles(self)

    @property
    def jobs(self) -> SandboxJobs:
        """List the commands of this sandbox and find one again."""
        return SandboxJobs(self)

    def wait(self, timeout: Optional[float] = WAIT) -> Sandbox:
        """Wait until the change that returned this sandbox is done. Raises
        :class:`SandboxFailed` if it ended in another way, and
        :class:`SandboxTimeout` after ``timeout`` seconds. Neither stops the
        work."""
        return block(self._wait(BLOCKING, timeout))

    async def wait_async(self, timeout: Optional[float] = WAIT) -> Sandbox:
        """:meth:`wait` without blocking the event loop."""
        return await self._wait(THREADS, timeout)

    def start(self, *, discard_memory: Optional[bool] = None, idle_timeout_seconds: Optional[int] = None,
              stop_after_seconds: Optional[int] = None, queue_timeout_seconds: Optional[int] = None, wait: bool = True,
              timeout: Optional[float] = WAIT, idempotency_key: Optional[str] = None) -> Sandbox:
        """Start a stopped sandbox from its files. A paused one is refused
        with ``memory_saved`` unless you set ``discard_memory=True``, because
        its saved programs would be lost. A start that waited longer than
        ``queue_timeout_seconds`` for room ends, and the sandbox stays as it
        was."""
        return block(self._change(BLOCKING, "start", wait, timeout, idempotency_key, discard_memory=discard_memory,
                                  idle_timeout_seconds=idle_timeout_seconds, stop_after_seconds=stop_after_seconds,
                                  queue_timeout_seconds=queue_timeout_seconds))

    def stop(self, *, wait: bool = True, timeout: Optional[float] = WAIT, idempotency_key: Optional[str] = None) -> Sandbox:
        """Stop the sandbox and keep its files. Its programs end, and so
        does the charge."""
        return block(self._change(BLOCKING, "stop", wait, timeout, idempotency_key))

    def pause(self, *, wait: bool = True, timeout: Optional[float] = WAIT, idempotency_key: Optional[str] = None) -> Sandbox:
        """Keep the sandbox's memory, programs and files, and end the
        charge. A nested sandbox can only stop."""
        return block(self._change(BLOCKING, "pause", wait, timeout, idempotency_key))

    def resume(self, *, idle_timeout_seconds: Optional[int] = None, stop_after_seconds: Optional[int] = None,
               queue_timeout_seconds: Optional[int] = None, wait: bool = True, timeout: Optional[float] = WAIT,
               idempotency_key: Optional[str] = None) -> Sandbox:
        """Continue a paused sandbox where it left off. A resume that waited
        longer than ``queue_timeout_seconds`` for room ends, and the sandbox
        stays paused with its memory."""
        return block(self._change(BLOCKING, "resume", wait, timeout, idempotency_key,
                                  idle_timeout_seconds=idle_timeout_seconds, stop_after_seconds=stop_after_seconds,
                                  queue_timeout_seconds=queue_timeout_seconds))

    def update(self, *, idle_timeout_seconds: Optional[int] = None, stop_after_seconds: Optional[int] = None,
               labels: Optional[Mapping[str, str]] = None, idempotency_key: Optional[str] = None) -> Sandbox:
        """Change this sandbox's labels, or when it pauses or stops by itself,
        at any time. What you leave out stays as it is.

        ``idle_timeout_seconds`` pauses it after this long without use. A
        running command, typing and an open connection are use. 0 means
        never. It stays with the sandbox. ``stop_after_seconds`` stops it
        this long after it started to run and keeps its files. 0 removes the
        end time. It holds for one run. A value in ``labels`` sets that label,
        and ``""`` removes it."""
        return block(self._update(BLOCKING, idempotency_key, idle_timeout_seconds=idle_timeout_seconds,
                                  stop_after_seconds=stop_after_seconds, labels=labels))

    def fork(self, name: Optional[str] = None, *, labels: Optional[Mapping[str, str]] = None,
             copy_labels: bool = False, idle_timeout_seconds: Optional[int] = None,
             stop_after_seconds: Optional[int] = None, queue_timeout_seconds: Optional[int] = None, wait: bool = True,
             timeout: Optional[float] = WAIT, idempotency_key: Optional[str] = None) -> Sandbox:
        """Start a new sandbox from the files of this stopped one, including
        any credentials on its disk. Like ``create``, it leaves nothing
        behind when it fails, except a copy that an earlier request with the
        same ``idempotency_key`` made and that was used since.

        ``labels`` are all the labels of the copy, and ``{}`` or none give it
        none, as before. With ``copy_labels=True`` it starts with this
        sandbox's labels as Heaven accepts the fork, and ``labels`` changes
        them: a value sets a label and ``""`` leaves one out. A repeat with
        the same ``idempotency_key`` then gets the same copy with the same
        labels, even after this sandbox's changed. It needs the status
        permission. This sandbox's own labels never change."""
        return block(self._fork(BLOCKING, wait, timeout, idempotency_key, name=name,
                                labels=labels, copy_labels=True if copy_labels else None,
                                idle_timeout_seconds=idle_timeout_seconds,
                                stop_after_seconds=stop_after_seconds, queue_timeout_seconds=queue_timeout_seconds))

    def cancel(self, *, idempotency_key: Optional[str] = None) -> Sandbox:
        """Cancel this start while it is queued. A sandbox with a save keeps
        it."""
        return block(self._cancel(BLOCKING, idempotency_key))

    def delete(self, *, wait: bool = True, timeout: Optional[float] = WAIT, idempotency_key: Optional[str] = None) -> Sandbox:
        """Delete the sandbox with its files, memory and command output.
        This cannot be undone."""
        return block(self._delete(BLOCKING, wait, timeout, idempotency_key))

    def __enter__(self) -> Sandbox:
        return self

    def __exit__(self, kind: Any, error: Optional[BaseException], trace: Any) -> None:
        block(self._leave(BLOCKING, error))

    async def __aenter__(self) -> Sandbox:
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await asyncio.to_thread(self.delete)

    def snapshot(self, name: str, *, timeout: float = WAIT, idempotency_key: Optional[str] = None) -> Dict[str, Any]:
        """Give the disk of this stopped or paused sandbox a name, to start
        new sandboxes from. It includes any credentials on the disk. This
        waits for the save to be copied, for up to ``timeout`` seconds."""
        return block(self._snapshot(BLOCKING, name, timeout, idempotency_key))

    def exec(self, command: str, *, cwd: Optional[str] = None, env: Optional[Mapping[str, str]] = None,
             stdin: Union[str, bytes, None] = None, stdin_open: bool = False, stdin_timeout_seconds: Optional[int] = None,
             execution_timeout_seconds: Optional[int] = None, on_stdout: Optional[Callable[[str], Any]] = None,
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

        ``timeout`` only ends the wait, and ``cancel`` on the job ends the
        command. A lost connection does not stop it or run it twice. Set
        ``wait=False`` to get the job as soon as the command has started.

        The command has no time limit unless you set
        ``execution_timeout_seconds``, 1 to 86400. Heaven cancels a command
        that still runs that long after it started, also when nobody waits
        for it. You get the job with its output, the ``state``
        ``cancelled`` and a ``reason`` with the code ``execution_timeout``.
        Its exit code can be 0, because a program can end that way when it is
        stopped. So a command has only succeeded when its ``state`` is
        ``finished`` and its ``exit_code`` is 0.

        With ``stdin_open=True`` and ``wait=False``, and without ``stdin``,
        the command's input stays open. Send it with ``write_stdin`` on the
        job and end it with ``close_stdin``. ``stdin_timeout_seconds``, 1 to 86400,
        cancels the command when no input arrives for that long before the
        end, for example because your program died. Its ``state`` is then
        ``cancelled``, whatever its exit code. Without it the command waits
        for as long as it runs."""
        return block(self._exec(BLOCKING, command, cwd=cwd, env=env, stdin=stdin, stdin_open=stdin_open,
                                stdin_timeout_seconds=stdin_timeout_seconds,
                                execution_timeout_seconds=execution_timeout_seconds, on_stdout=on_stdout, on_stderr=on_stderr,
                                wait=wait, timeout=timeout, idempotency_key=idempotency_key))

    async def exec_async(self, command: str, *, cwd: Optional[str] = None, env: Optional[Mapping[str, str]] = None,
                         stdin: Union[str, bytes, None] = None, stdin_open: bool = False,
                         stdin_timeout_seconds: Optional[int] = None, execution_timeout_seconds: Optional[int] = None,
                         on_stdout: Optional[Callable[[str], Any]] = None, on_stderr: Optional[Callable[[str], Any]] = None,
                         wait: bool = True, timeout: Optional[float] = None,
                         idempotency_key: Optional[str] = None) -> SandboxJob:
        """:meth:`exec` without blocking the event loop. ``on_stdout`` and
        ``on_stderr`` can be coroutine functions. Cancelling the task leaves
        the command running. Its job ID is the ``idempotency_key``, so pass
        one to find it again."""
        return await self._exec(THREADS, command, cwd=cwd, env=env, stdin=stdin, stdin_open=stdin_open,
                                stdin_timeout_seconds=stdin_timeout_seconds,
                                execution_timeout_seconds=execution_timeout_seconds, on_stdout=on_stdout, on_stderr=on_stderr,
                                wait=wait, timeout=timeout, idempotency_key=idempotency_key)

    def exec_argv(self, argv: Sequence[str], *, cwd: Optional[str] = None, env: Optional[Mapping[str, str]] = None,
                  stdin: Union[str, bytes, None] = None, stdin_open: bool = False, stdin_timeout_seconds: Optional[int] = None,
                  execution_timeout_seconds: Optional[int] = None, on_stdout: Optional[Callable[[str], Any]] = None,
                  on_stderr: Optional[Callable[[str], Any]] = None, wait: bool = True, timeout: Optional[float] = None,
                  idempotency_key: Optional[str] = None) -> SandboxJob:
        """Run a program with exactly these arguments. Bash finds the
        program and reads nothing in them: spaces, quotes, ``$`` and ``;``
        arrive as they are, so they can come from anywhere::

            box.exec_argv(["grep", "-r", pattern, "src"])

        It takes the options of :meth:`exec`."""
        return self.exec(_wire.command_line(argv), cwd=cwd, env=env, stdin=stdin, stdin_open=stdin_open,
                         stdin_timeout_seconds=stdin_timeout_seconds, execution_timeout_seconds=execution_timeout_seconds,
                         on_stdout=on_stdout, on_stderr=on_stderr, wait=wait, timeout=timeout, idempotency_key=idempotency_key)

    def result(self, job: str) -> SandboxJob:
        """Read a command by its job ID. This never runs it again."""
        return block(self._result(BLOCKING, job))

    def logs(self, job: str, after: Optional[str] = None) -> SandboxJob:
        """Read only what a command printed after ``after``, which is the
        ``next`` of an earlier read. One read can have less than everything,
        also after the command has ended. ``stream`` on the job reads it
        all."""
        return block(self._logs(BLOCKING, job, after))

    def upload(self, local: Union[str, os.PathLike[str]], remote: str) -> SandboxCopy:
        """Copy a file or a whole folder into the sandbox, of any size.

        ``remote`` is its new path, and a relative one starts in ``/work``.
        Links and permissions are kept. Files of the same name are replaced
        and others stay. Nothing changes until all of it has arrived."""
        return _folder.upload(self._api._client, self.id, os.fspath(local), remote)

    def download(self, remote: str, local: Union[str, os.PathLike[str]]) -> SandboxCopy:
        """Copy a file or a whole folder out of the sandbox, of any size.

        ``local`` is its new path. Links and permissions are kept, and
        nothing is ever written outside ``local``. Files of the same name are
        replaced and others stay. Nothing changes until all of it has
        arrived."""
        return _folder.download(self._api._client, self.id, remote, os.fspath(local))

    def read_file(self, path: str) -> bytes:
        """Read a file of up to 1 MiB."""
        return block(self._read_file(BLOCKING, path))

    def write_file(self, path: str, data: Union[str, bytes], *, idempotency_key: Optional[str] = None) -> int:
        """Write a file of up to 1 MiB and return its size in bytes. Its
        folder must exist. :meth:`upload` copies larger ones."""
        return block(self._write_file(BLOCKING, path, data, idempotency_key))

    def transfer(self, step: Dict[str, Any], *, run: Optional[str] = None, data: Optional[bytes] = None) -> Dict[str, Any]:
        """Send one step of a transfer yourself. :meth:`upload` and
        :meth:`download` do all of them for you. Pass the ``run`` that the
        start step returned to every later step. A chunk has up to 512 KiB.
        Commit with the SHA-256 digest of the whole file."""
        return block(self._transfer(BLOCKING, step, run, data))

    def storage(self) -> Dict[str, Any]:
        """Read the size and time of the sandbox's save."""
        return block(self._storage(BLOCKING))

    def preview(self, port: int, *, visibility: str = "private", expires_in_seconds: Optional[int] = None,
                idempotency_key: Optional[str] = None) -> Dict[str, Any]:
        """Get a web address for a port. An app on 0.0.0.0 is always
        reached. One on localhost only is reached only by project members
        signed in to a private preview, where the sandbox supports it, never
        by a program.

        ``url`` in the answer is for a browser. Only people in the project
        can open it unless you choose ``link`` or ``public``. ``origin`` is
        the app's own address. A program opens it with the headers from
        ``client.preview_headers()``."""
        return block(self._preview(BLOCKING, idempotency_key, port=port, visibility=visibility,
                                   expires_in_seconds=expires_in_seconds))

    def previews(self) -> List[Dict[str, Any]]:
        """List the sandbox's web previews."""
        return block(self._previews(BLOCKING))

    def withdraw(self, name: str, revision: int, *, idempotency_key: Optional[str] = None) -> bool:
        """Close a web preview, if ``revision`` is still its current one."""
        return block(self._withdraw(BLOCKING, name, revision, idempotency_key))


class SandboxJob(JobCore):
    """A command as it was when it was read.

    Attributes:
        id: the job ID.
        sandbox_id: the ID of the sandbox it runs in.
        state: ``running``, ``finished``, ``cancelled`` (also when the
            sandbox was stopped, when no input came for
            ``stdin_timeout_seconds`` or when the command ran for
            ``execution_timeout_seconds``) or ``unknown``, which means that
            Heaven lost the result. It never runs the command again.
        reason: why the command ended, if the exit code does not say. Its
            ``code`` is ``out_of_memory``, ``sandbox_stopped``,
            ``execution_timeout`` or ``result_lost``.
        exit_code: set once the command has ended. One that was cancelled
            can have any, also 0, so look at ``state`` too.
        stdout, stderr: what it printed. Bytes that are not text are replaced.
        stdout_raw, stderr_raw: the same output, byte for byte.
        truncated: some of the output is missing. Heaven keeps the first 2 MiB
            and the last 6 MiB of a command.
        next: pass it to ``logs`` or ``stream`` to read only what comes after.
    """

    #: The sandbox it runs in, as you had it when you ran or read the command.
    #: A command from ``reattach`` has none, so this raises AttributeError.
    sandbox: Sandbox

    def wait(self, timeout: Optional[float] = None) -> SandboxJob:
        """Wait until the command ends. There is no time limit unless you set
        ``timeout``, in seconds. Ending the wait leaves the command running."""
        return block(self._wait(BLOCKING, timeout))

    async def wait_async(self, timeout: Optional[float] = None) -> SandboxJob:
        """:meth:`wait` without blocking the event loop."""
        return await self._wait(THREADS, timeout)

    def stream(self, after: Optional[str] = None) -> Iterator[SandboxJob]:
        """Follow the output as the command writes it, until it ends. Each
        item holds only what is new::

            job = box.exec("pytest", wait=False)
            for chunk in job.stream():
                print(chunk.stdout + chunk.stderr, end="")
            print(job.wait().exit_code)

        A chunk whose ``truncated`` is set, which can be empty, says that
        output is missing there. After a lost connection the stream goes on
        where it was. Pass the ``next`` of an earlier read to go on from
        there, or ``""`` to begin at the start. A command from ``reattach``
        goes on after its reference's ``after`` by itself. To join the output
        of two programs, use ``stdout_raw`` and ``stderr_raw``: text can be
        cut in the middle of a character."""
        reader = Follow(self, self._after if after is None else after)
        while not reader.done:
            chunk = block(reader.read(BLOCKING))
            if reader.news:
                yield chunk

    def stream_async(self, after: Optional[str] = None) -> AsyncIterator[SandboxJob]:
        """:meth:`stream` without blocking the event loop."""
        return self._stream(THREADS, after)

    def write_stdin(self, data: Union[str, bytes], *, offset: Optional[int] = None, timeout: Optional[float] = None) -> int:
        """Send the command more input, of any size, and wait until it has
        taken all of it. Start the command with ``stdin_open=True`` and
        ``wait=False``::

            job = box.exec("sort", stdin_open=True, wait=False)
            job.write_stdin("b\\na\\n")
            job.close_stdin()
            print(job.wait().stdout)

        A command that is slow to read makes this wait. ``timeout``, in
        seconds, ends only that wait, with :class:`SandboxTimeout`. When this
        raises, the command may have a part of ``data``. Call it again with
        the same data, and the command gets nothing twice. Until then other
        data and ``close_stdin`` are refused with the code
        ``stdin_conflict``, and nothing is sent.

        The result is the position after ``data``, in bytes from the start
        of the input. ``offset`` says where ``data`` begins. You need it for
        a command that has input from another program or from an earlier run
        of yours, after ``reattach`` or an ``exec`` with the same
        ``idempotency_key``. Otherwise this raises a :class:`HeavenError`
        with the code ``stdin_offset``. Either send the same input again
        from ``offset=0``, or go on from the result of ``stdin_offset``.
        Heaven skips what the command has and does not compare it, so data
        that differs from what was sent before gets lost.

        If the command takes no more input before it has all of ``data``,
        this raises the code ``stdin_closed``. If ``offset`` would leave a
        gap, the code is ``stdin_offset`` too, and if another program writes
        at the same time, ``stdin_conflict``. Empty data is not sent. It only
        asks for the ``stdin_offset``."""
        return block(self._write_stdin(BLOCKING, data, offset, timeout))

    def stdin_offset(self, *, timeout: Optional[float] = None) -> int:
        """How many bytes of input the command has. Asking also says that you
        are still there, for ``stdin_timeout_seconds``. It raises a
        :class:`HeavenError` with the code ``stdin_closed`` once the command
        takes no more input, because Heaven then no longer knows."""
        return block(self._stdin_offset(BLOCKING, timeout))

    def close_stdin(self, *, offset: Optional[int] = None, timeout: Optional[float] = WAIT) -> None:
        """End the command's input, so it reads the end of the file, and wait
        until that is done. Closing it again does nothing.

        For a command that has input from another program, ``offset`` says
        how long the whole input is. Without it, or when the command has
        more or less, this raises a :class:`HeavenError` with the code
        ``stdin_offset``. After a ``write_stdin`` that did not end the code is
        ``stdin_conflict``. The input then stays open, so a part never looks
        like all of it."""
        block(self._close_stdin(BLOCKING, offset, timeout))

    def cancel(self, *, force: bool = False, wait: bool = True, timeout: Optional[float] = WAIT) -> SandboxJob:
        """End the command and everything it started, and wait until it has
        ended. What is left after 10 seconds is killed, or at once with
        ``force=True``. A command that had already ended keeps its result."""
        return block(self._cancel(BLOCKING, force, wait, timeout))


Sandboxes._box, Sandboxes._job = Sandbox, SandboxJob

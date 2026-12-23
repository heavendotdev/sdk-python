"""AsyncHeaven. The tests of the blocking client run on it too, so both keep
the same promises. The others are about the event loop."""
import asyncio
import gc
import inspect
import os
import pathlib
import tempfile
import threading
import time
import unittest
from typing import Any, List
from unittest import mock

import fake_heaven
import test_client
import test_connections
import test_contract
import test_files
import test_find
import test_folder
import test_go_folder
import test_input
import test_jobs
import test_output
import test_recovery
import test_restarts
import test_sandboxes
import test_start_options
from fake_heaven import DROP, HeavenTest, job, refusal, sandbox

import heaven
from heaven import AsyncHeaven, HeavenError, SandboxCopy, SandboxTimeout

try:
    import httpx  # noqa: F401
except ImportError:
    # script/check.sh installs it for these tests, and then they must run.
    if os.environ.get("HEAVEN_SDK_ASYNC") == "1":
        raise
    raise unittest.SkipTest("AsyncHeaven needs httpx") from None


class Blocked:
    """An object of the asynchronous client that a test uses as if it were
    one of the blocking client."""

    def __init__(self, loop: asyncio.AbstractEventLoop, inner: Any) -> None:
        self.__dict__.update(_loop=loop, _inner=inner)

    def _show(self, value: Any) -> Any:
        if inspect.iscoroutine(value):
            try:
                value = self._loop.run_until_complete(value)
            except Exception as error:
                if hasattr(error, "handle"):
                    error.handle = self._show(error.handle)
                raise
        if inspect.isasyncgen(value):
            return self._each(value)
        if type(value) in (list, tuple):
            return type(value)(self._show(item) for item in value)
        return Blocked(self._loop, value) if type(value).__name__.startswith("Async") else value

    def _each(self, items: Any) -> Any:
        async def following() -> Any:
            return await items.__anext__()

        while True:
            try:
                item = self._show(following())
            except StopAsyncIteration:
                return
            yield item

    def __getattr__(self, name: str) -> Any:
        if name.endswith("_async"):
            return getattr(self._inner, name[:-len("_async")])
        value = getattr(self._inner, name)
        return (lambda *a, **k: self._show(value(*a, **k))) if inspect.ismethod(value) else self._show(value)

    def __enter__(self) -> Any:
        return self._show(self._inner.__aenter__())

    def __exit__(self, *exc: Any) -> None:
        self._show(self._inner.__aexit__(*exc))


class InLoop:
    """Runs a test of the blocking client on the asynchronous one."""

    def setUp(self) -> None:
        super().setUp()  # type: ignore[misc]
        self.loop = asyncio.new_event_loop()
        self.clients: List[AsyncHeaven] = []

        def client(server: Any, **options: Any) -> Any:
            made = AsyncHeaven("project-key", base_url="http://127.0.0.1:%d" % server.port, **options)
            self.clients.append(made)
            return Blocked(self.loop, made)

        patch = mock.patch.object(fake_heaven.FakeHeaven, "client", client)
        patch.start()
        self.addCleanup(self.loop.close)  # type: ignore[attr-defined]
        self.addCleanup(lambda: [self.loop.run_until_complete(made.close()) for made in self.clients])  # type: ignore[attr-defined]
        self.addCleanup(patch.stop)  # type: ignore[attr-defined]


class AsyncRetryTest(InLoop, test_client.RetryTest):
    test_a_request_that_times_out_is_sent_again = None  # type: ignore[assignment]  # it looks inside the blocking client


class AsyncContractTest(InLoop, test_contract.ContractTest):
    pass


class AsyncFilesTest(InLoop, test_files.FilesTest):
    pass


class AsyncContentTest(InLoop, test_files.ContentTest):
    pass


class AsyncGetOrCreateTest(InLoop, test_find.GetOrCreateTest):
    pass


class AsyncReferenceTest(InLoop, test_find.ReferenceTest):
    pass


class AsyncPagesTest(InLoop, test_find.PagesTest):
    pass


class AsyncArgumentsTest(InLoop, test_find.ArgumentsTest):
    pass


class AsyncFolderTest(InLoop, test_folder.FolderTest):
    pass


class AsyncGoFolderTest(InLoop, test_go_folder.GoFolderTest):
    pass


class AsyncInputTest(InLoop, test_input.InputTest):
    pass


class AsyncJobsTest(InLoop, test_jobs.JobsTest):
    pass


class AsyncExecutionTimeoutTest(InLoop, test_jobs.ExecutionTimeoutTest):
    pass


class AsyncOutputTest(InLoop, test_output.OutputTest):
    pass


class AsyncRecoveryTest(InLoop, test_recovery.RecoveryTest):
    pass


class AsyncQueueDeadlineTest(InLoop, test_recovery.QueueDeadlineTest):
    pass


class AsyncRestartTest(InLoop, test_restarts.RestartTest):
    pass


class AsyncStartOptionsTest(InLoop, test_start_options.StartOptionsTest):
    pass


class AsyncSandboxesTest(InLoop, test_sandboxes.SandboxesTest):
    test_cancelling_a_repeated_create_leaves_a_sandbox_that_was_used = None  # type: ignore[assignment]  # LoopTest does

    def test_a_with_block_deletes_the_sandbox_when_it_raises(self):
        # The delete is sent without a wait, so a second cancellation cannot
        # stop it.
        server = self.serve(sandbox("running"), sandbox("deleting"), sandbox("deleted"))
        with self.assertRaisesRegex(RuntimeError, "block"):
            with server.client().sandboxes.create():
                raise RuntimeError("block")
        self.assertEqual(server.lines, ["POST /v2/sandboxes", "DELETE /v2/sandboxes/s", "GET /v2/runs/r?wait_seconds=20"])


class AlikeTest(unittest.TestCase):
    def test_both_clients_have_the_same_methods_with_the_same_options(self):
        for blocking, native in ((heaven.Heaven, heaven.AsyncHeaven), (heaven.Sandboxes, heaven.AsyncSandboxes),
                                 (heaven.Sandbox, heaven.AsyncSandbox), (heaven.SandboxJob, heaven.AsyncSandboxJob),
                                 (heaven.SandboxFiles, heaven.AsyncSandboxFiles), (heaven.SandboxJobs, heaven.AsyncSandboxJobs)):
            def public(kind):
                return {name for name in dir(kind) if not name.startswith("_") and not name.endswith("_async")}

            self.assertEqual(public(blocking), public(native))
            for name in public(blocking):
                ours, theirs = getattr(blocking, name), getattr(native, name)
                if not inspect.isfunction(ours):
                    continue
                self.assertEqual([(p.name, p.kind, p.default, p.annotation) for p in inspect.signature(ours).parameters.values()],
                                 [(p.name, p.kind, p.default, p.annotation) for p in inspect.signature(theirs).parameters.values()],
                                 f"{blocking.__name__}.{name}")
        self.assertEqual(set(heaven.SandboxOptions.__annotations__) | {"self", "name"},
                         set(inspect.signature(heaven.Sandboxes.create).parameters))


class LoopTest(HeavenTest):
    """What only an event loop can do, or get wrong."""

    def client(self, server, **options):
        return AsyncHeaven("project-key", base_url="http://127.0.0.1:%d" % server.port, **options)

    def test_many_waits_take_no_thread(self):
        release, arrived = threading.Event(), threading.Semaphore(0)

        def answer(r):
            if r.method == "GET":
                arrived.release()
                release.wait(20)
                return sandbox("running", sandbox=r.path.split("/")[-1], run=r.path.split("/")[-1])
            name = r.json["name"]
            return sandbox("queued", sandbox=name, run=name)

        server = self.serve(answer=answer)

        async def main():
            async with self.client(server) as client:
                before = threading.active_count()
                waits = [asyncio.ensure_future(client.sandboxes.create(f"b{i}")) for i in range(100)]
                for _ in range(100):
                    while not arrived.acquire(blocking=False):
                        await asyncio.wait({asyncio.ensure_future(asyncio.sleep(0)), *waits}, timeout=0.01)
                held = [t.name for t in threading.enumerate() if "process_request_thread" not in t.name]
                release.set()
                boxes = await asyncio.gather(*waits)
                return before, held, [box.id for box in boxes]

        before, held, ids = asyncio.run(main())
        self.assertLessEqual(len(held), before)
        self.assertEqual(ids, [f"b{i}" for i in range(100)])

    def test_the_client_works_in_one_event_loop_after_another(self):
        server = self.serve(answer=lambda r: (200, {"path": r.path}))
        client = self.client(server)

        async def main():
            got = [await client.request("GET", "/v2/a") for _ in range(3)]
            await client.close()
            return got

        for _ in range(3):
            self.assertEqual(asyncio.run(main()), [{"path": "/v2/a"}] * 3)
        self.assertEqual([r.conn for r in server.seen], [0, 0, 0, 1, 1, 1, 2, 2, 2])

    def cancelled(self, server, work, arrived, release=None, again=False):
        """Cancel ``work`` once ``arrived`` is set, and return its error. The
        event loop must have nothing to log about it."""
        logged = []

        async def main():
            asyncio.get_running_loop().set_exception_handler(lambda loop, context: logged.append(context))
            async with self.client(server) as client:
                task = asyncio.ensure_future(work(client.sandboxes))
                await asyncio.to_thread(arrived.wait, 10)
                task.cancel()
                if again:
                    await asyncio.wait({task}, timeout=0.05)
                    task.cancel()
                if release:
                    release.set()
                await asyncio.wait({task}, timeout=20)
                self.assertTrue(task.done())
                return asyncio.CancelledError() if task.cancelled() else task.exception()

        error = asyncio.run(main())
        gc.collect()  # An error that nobody read is logged when its task goes.
        self.assertEqual(logged, [])
        return error

    def test_a_cancelled_create_or_fork_leaves_no_sandbox_wherever_it_was(self):
        for change in ("create", "fork"):
            for held in ("POST", "GET", "DELETE"):
                for again in (False, True):
                    with self.subTest(change=change, held=held, again=again):
                        arrived, release = threading.Event(), threading.Event()

                        def answer(r):
                            if r.path == "/v2/sandboxes/s" and r.method == "GET":
                                return sandbox("stopped")
                            # Held in the wait first, then in the delete.
                            if r.method == held or held == "DELETE" and r.method == "GET":
                                arrived.set()
                                release.wait(10)
                            return sandbox("deleted" if r.method == "DELETE" else "queued", sandbox="new")

                        async def work(api):
                            return await (api.create() if change == "create" else (await api.get("s")).fork())

                        server = self.serve(answer=answer)
                        error = self.cancelled(server, work, arrived, release, again)
                        self.assertIsInstance(error, asyncio.CancelledError)
                        self.assertEqual([r.path for r in server.seen if r.method == "DELETE"], ["/v2/sandboxes/new"])

    def test_a_cancelled_create_or_fork_that_repeats_a_key_leaves_a_sandbox_that_was_used(self):
        for change in ("create", "fork"):
            for held in ("POST", "GET"):
                for first, seen in (("queued", "starting"), ("starting", "starting"), ("queued", "pausing"), ("starting", "stopping"),
                                    ("pausing", "pausing"), ("stopping", "stopping"), ("deleting", "deleting"), ("running", None),
                                    ("paused", None), ("stopped", None), ("a state from later", None)):
                    if held == "GET" and seen is None:
                        continue  # Nothing is waited for then.
                    arrived, release, reads = threading.Event(), threading.Event(), []

                    def answer(r):
                        if r.path == "/v2/sandboxes/s":
                            return sandbox("stopped")
                        if r.method == "DELETE":
                            return sandbox("deleted", sandbox="new")
                        if r.method == "GET":
                            reads.append(r)
                        # The second read is held, so the first one was seen.
                        if r.method == "POST" == held or len(reads) == 2:
                            arrived.set()
                            release.wait(10)
                        return sandbox(first if r.method == "POST" else seen, sandbox="new")

                    async def work(api):
                        await (api.create if change == "create" else (await api.get("s")).fork)(idempotency_key="mine")

                    with self.subTest(change=change, held=held, first=first, seen=seen):
                        server = self.serve(answer=answer)
                        self.assertIsInstance(self.cancelled(server, work, arrived, release), asyncio.CancelledError)
                        unused = first in ("queued", "starting") and (held == "POST" or seen == "starting")
                        self.assertEqual([r.path for r in server.seen if r.method == "DELETE"], ["/v2/sandboxes/new"] * unused)

    def test_a_cancelled_create_or_fork_whose_answer_lacks_the_run_deletes_nothing(self):
        for change in ("create", "fork"):
            for key in ("mine", None):
                arrived, release = threading.Event(), threading.Event()

                def answer(r):
                    if r.method == "GET":
                        return sandbox("stopped")
                    arrived.set()
                    release.wait(10)
                    return sandbox("queued", sandbox="new", run=None)

                async def work(api):
                    await (api.create if change == "create" else (await api.get("s")).fork)(idempotency_key=key)

                with self.subTest(change=change, key=key):
                    server = self.serve(answer=answer)
                    error = self.cancelled(server, work, arrived, release)
                    self.assertIsInstance(error, HeavenError)
                    self.assertEqual((error.code, error.sandbox, error.outcome_unknown), ("no_answer", "new", True))
                    self.assertEqual([(r.method, r.key) for r in server.seen if r.method != "GET"], [("POST", error.idempotency_key)])

    def test_a_cancelled_get_or_create_deletes_nothing_and_another_client_has_the_sandbox(self):
        for held in ("POST", "GET"):
            arrived, release, made = threading.Event(), threading.Event(), []

            def answer(r):
                if r.method == "POST":
                    made.append(r.json["name"])
                elif not made:
                    return refusal(404, "not_found")
                if r.method == held and not release.is_set() and not r.path.startswith("/v2/sandboxes/"):
                    arrived.set()
                    release.wait(10)
                return sandbox("queued" if r.path != "/v2/runs/r" else "running")

            server = self.serve(answer=answer)
            error = self.cancelled(server, lambda api: api.get_or_create("web"), arrived, release)
            self.assertIsInstance(error, asyncio.CancelledError)

            async def other():
                async with self.client(server) as client:
                    box, created = await client.sandboxes.get_or_create("web")
                    return (await box.wait()).state, created

            self.assertEqual(asyncio.run(other()), ("running", False))
            self.assertEqual((made, [line for line in server.lines if line.startswith("DELETE")]), (["web"], []))

    def test_a_cancelled_wait_without_a_run_changes_nothing(self):
        arrived, release = threading.Event(), threading.Event()

        def answer(r):
            if r.query:
                arrived.set()
                release.wait(10)
            return sandbox("queued", sandbox="sb_1", run=None)

        async def work(api):
            await (await api.get("web")).wait()

        server = self.serve(answer=answer)
        began = time.monotonic()
        self.assertIsInstance(self.cancelled(server, work, arrived), asyncio.CancelledError)
        self.assertLess(time.monotonic() - began, 2)
        release.set()
        self.assertEqual(server.lines, ["GET /v2/sandboxes/web", "GET /v2/sandboxes/sb_1?wait_seconds=20"])

    def test_a_cancelled_create_that_could_not_be_deleted_names_the_sandbox(self):
        arrived = threading.Event()

        def answer(r):
            if r.method == "DELETE":
                return refusal(403, "permission_missing")
            if r.method == "GET":
                arrived.set()
            return sandbox("queued")

        error = self.cancelled(self.serve(answer=answer), lambda api: api.create(), arrived)
        self.assertIsInstance(error, HeavenError)
        self.assertEqual((error.code, error.run), ("cleanup_failed", "r"))

    def test_a_cancelled_create_that_heaven_may_have_accepted_says_so(self):
        for last, expected in ((refusal(503, "unavailable", retry_after_seconds=30), "cleanup_failed"), (DROP, "cleanup_failed"),
                               (refusal(409, "wrong_state", outcome_unknown=True), "cleanup_failed"),
                               (refusal(402, "insufficient_credit"), None)):
            for again in (False, True):
                arrived, release = threading.Event(), threading.Event()

                def answer(r):
                    arrived.set()
                    release.wait(10)
                    return last

                server = self.serve(answer=answer)
                error = self.cancelled(server, lambda api: api.create(), arrived, release, again)
                if expected is None:
                    # Heaven refused it, so there is nothing to say.
                    self.assertIsInstance(error, asyncio.CancelledError)
                    continue
                self.assertIsInstance(error, HeavenError)
                self.assertEqual((error.code, error.outcome_unknown, {error.idempotency_key}),
                                 (expected, True, {r.key for r in server.seen}))
                self.assertIn(error.idempotency_key, str(error))

    def test_a_cancelled_exec_leaves_no_command_that_nobody_knows(self):
        for wait in (True, False):
            for again in (False, True):
                arrived, release = threading.Event(), threading.Event()

                def answer(r):
                    if r.path.endswith("/exec"):
                        arrived.set()
                        release.wait(10)
                        return job("running", job=r.key)
                    return job("running") if "/jobs/" in r.path else sandbox("running")

                async def work(api):
                    await (await api.get("s")).exec("cat", stdin_open=not wait, wait=wait)

                server = self.serve(answer=answer)
                self.assertIsInstance(self.cancelled(server, work, arrived, release, again), asyncio.CancelledError)
                [sent] = [r for r in server.seen if r.path.endswith("/exec")]
                self.assertEqual(server.seen[-1].path, f"/v2/sandboxes/s/jobs/{sent.key}/cancel")
                self.assertEqual(len(server.seen), 3)

    def test_a_cancelled_exec_that_heaven_may_have_accepted_names_its_job(self):
        lost = refusal(404, "not_found")
        for ending, expected in ((lost, "cleanup_failed"), (DROP, "cleanup_failed"), (job("cancelled"), None)):
            arrived, release = threading.Event(), threading.Event()

            def answer(r):
                if r.path.endswith("/exec"):
                    arrived.set()
                    release.wait(8)  # longer than the caller waits for it
                    return DROP
                return ending if r.path.endswith("/cancel") else sandbox("running")

            async def work(api):
                await (await api.get("s")).exec("make")

            server = self.serve(answer=answer)
            began = time.monotonic()
            with mock.patch.object(heaven.client, "GRACE", 0.1), mock.patch.object(heaven._core, "GRACE", 0.1):
                error = self.cancelled(server, work, arrived)
            self.assertLess(time.monotonic() - began, 3)
            release.set()
            key = next(r.key for r in server.seen if r.path.endswith("/exec"))
            if expected is None:
                self.assertIsInstance(error, asyncio.CancelledError)
                continue
            self.assertIsInstance(error, HeavenError)
            self.assertEqual((error.code, error.job, error.idempotency_key, error.outcome_unknown), (expected, key, key, True))
            self.assertIn(key, str(error))

    def test_a_cancelled_task_never_ends_a_command_that_somebody_can_have(self):
        def work(**options):
            async def run(api):
                box = await api.get("s")
                if options.pop("later", False):
                    await (await box.exec("make", wait=False)).wait()
                await box.exec("make", **options)
            return run

        for held, options in (("/exec", {"idempotency_key": "mine"}), ("/exec", {"idempotency_key": "mine", "wait": False}),
                              ("/jobs/", {}), ("/jobs/", {"later": True})):
            arrived, release = threading.Event(), threading.Event()

            def answer(r):
                if held in r.path:
                    arrived.set()
                    release.wait(10)
                return sandbox("running") if r.path == "/v2/sandboxes/s" else job("running")

            server = self.serve(answer=answer)
            began = time.monotonic()
            self.assertIsInstance(self.cancelled(server, work(**options), arrived), asyncio.CancelledError)
            self.assertLess(time.monotonic() - began, 2)
            release.set()
            self.assertFalse([line for line in server.lines if "cancel" in line])

    def test_a_cancelled_exec_async_leaves_its_command_running_as_it_always_did(self):
        arrived, release = threading.Event(), threading.Event()

        def answer(r):
            if r.path.endswith("/exec"):
                arrived.set()
                release.wait(10)
                return job("running")
            return sandbox("running")

        server = self.serve(answer=answer)

        async def main():
            box = await asyncio.to_thread(server.client().sandboxes.get, "s")
            task = asyncio.ensure_future(box.exec_async("make", wait=False))
            await asyncio.to_thread(arrived.wait, 10)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            release.set()

        asyncio.run(main())
        self.assertFalse([line for line in server.lines if "cancel" in line])

    def test_the_time_limits_of_asyncio_work_and_do_not_hide_what_is_left(self):
        def answer(r):
            if r.path.endswith("/exec"):
                time.sleep(0.4)
                return job("running", job=r.key)
            return ending if r.path.endswith("/cancel") else sandbox("running")

        async def main():
            async with self.client(server) as client:
                await asyncio.wait_for((await client.sandboxes.get("s")).exec("make"), 0.1)

        for ending, expected in ((job("cancelled"), asyncio.TimeoutError), (refusal(403, "permission_missing"), HeavenError)):
            server = self.serve(answer=answer)
            with self.assertRaises(expected) as raised:
                asyncio.run(main())
            self.assertTrue(server.lines[-1].endswith("/cancel"))
            if expected is HeavenError:
                self.assertEqual((raised.exception.code, raised.exception.outcome_unknown), ("cleanup_failed", False))
                self.assertIn(raised.exception.job, server.lines[-1])

    def test_cleaning_up_after_a_cancellation_has_a_limit_and_an_error_names_what_is_left(self):
        async def block(api):
            async with await api.create() as box:
                await box.exec("make")

        async def batch(api):
            await api.run_batch(["make"], max_concurrency=1)

        for work, held in ((lambda api: api.create(), "/runs/"), (block, "/jobs/"), (batch, "/jobs/")):
            arrived, release = threading.Event(), threading.Event()

            def answer(r):
                if r.method == "DELETE":
                    release.wait(8)
                elif held in r.path:
                    arrived.set()
                if r.path.endswith("/exec") or "/jobs/" in r.path:
                    return job("running")
                return sandbox("queued" if held == "/runs/" else "running")

            began = time.monotonic()
            server = self.serve(answer=answer)
            with mock.patch.object(heaven.client, "GRACE", 0.1), mock.patch.object(heaven._core, "GRACE", 0.1):
                error = self.cancelled(server, work, arrived)
            took = time.monotonic() - began
            release.set()
            self.assertIsInstance(error, HeavenError)
            self.assertEqual((error.code, error.sandbox), ("cleanup_failed", "s"))
            self.assertLess(took, 3)

    def test_a_cancelled_block_deletes_its_sandbox(self):
        arrived, release = threading.Event(), threading.Event()

        def answer(r):
            if "/jobs/" in r.path:
                arrived.set()
                release.wait(10)  # The command runs until its block has ended.
                return job("running")
            return job("running") if r.path.endswith("/exec") else sandbox("deleted" if r.method == "DELETE" else "running")

        async def work(api):
            async with await api.create() as box:
                await box.exec("sleep 9")

        for again in (False, True):
            arrived.clear()
            release.clear()
            server = self.serve(answer=answer)
            self.assertIsInstance(self.cancelled(server, work, arrived, again=again), asyncio.CancelledError)
            release.set()
            # The wait that was cancelled and one delete, in whatever order the server saw them.
            self.assertEqual(sorted(line for line in server.lines if not line.startswith("POST")),
                             ["DELETE /v2/sandboxes/s", "GET /v2/sandboxes/s/jobs/j?wait_seconds=20"])
            # The command was not cancelled. It ended with its sandbox.
            self.assertFalse([line for line in server.lines if line.endswith("/cancel")])

    def test_a_cancelled_write_goes_on_where_it_was(self):
        command = test_input.Command()
        arrived, release, held = threading.Event(), threading.Event(), [True]

        def answer(r):
            reply = command(r)
            if len(command.parts) == 2 and held[0]:
                held[0] = False
                arrived.set()
                release.wait(10)
            return reply

        server = self.serve(answer=answer)
        data = b"x" * test_input.PART + b"tail"

        async def main():
            async with self.client(server) as client:
                started = await (await client.sandboxes.get("s")).exec("cat", stdin_open=True, wait=False)
                writing = asyncio.ensure_future(started.write_stdin(data))
                await asyncio.to_thread(arrived.wait, 10)
                writing.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await writing
                release.set()
                for other in (started.close_stdin(), started.write_stdin("other")):
                    sent = len(server.seen)
                    with self.assertRaises(HeavenError) as raised:
                        await other
                    self.assertEqual((raised.exception.code, raised.exception.job, raised.exception.details, len(server.seen)),
                                     ("stdin_conflict", "j", {"offset": 0}, sent))
                await started.write_stdin(data)
                # Writes of several tasks go one after another.
                await asyncio.gather(*[started.write_stdin(bytes([65 + i]) * 3) for i in range(5)])
                await started.close_stdin()

        asyncio.run(main())
        self.assertEqual(command.got[:len(data)], data)
        self.assertEqual({command.got[i:i + 3] for i in range(len(data), len(command.got), 3)},
                         {bytes([65 + i]) * 3 for i in range(5)})

    def test_a_cancelled_batch_deletes_what_it_started(self):
        arrived, active, lock = threading.Semaphore(0), set(), threading.Lock()

        def answer(r):
            with lock:
                if r.path == "/v2/sandboxes":
                    active.add(f"s{len(active)}")
                    return sandbox("running", sandbox=f"s{len(active) - 1}")
                if r.method == "DELETE":
                    active.discard(r.path.split("/")[3])
                    return sandbox("deleted")
            if "/jobs/" in r.path:
                arrived.release()
            return job("running")

        server = self.serve(answer=answer)

        async def main():
            async with self.client(server) as client:
                running = asyncio.ensure_future(client.sandboxes.run_batch(["a", "b", "c"], max_concurrency=2))
                for _ in range(2):
                    await asyncio.to_thread(arrived.acquire, True, 10)
                running.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await running

        asyncio.run(main())
        self.assertEqual(active, set())
        self.assertEqual(server.lines.count("POST /v2/sandboxes"), 2)

    def test_a_cancelled_copy_is_called_off_and_leaves_nothing(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        top = pathlib.Path(folder.name)
        (top / "big").write_bytes(os.urandom(6 * 512 * 1024))
        content = (top / "big").read_bytes()
        calls = {"upload": lambda box: box.upload(top / "big", "big"), "download": lambda box: box.download("big", top / "back"),
                 "write": lambda box: box.fs.write("big", content), "read": lambda box: box.fs.read("big")}
        for call in calls.values():
            arrived, release = threading.Event(), threading.Event()

            def answer(r):
                if r.path.endswith("/files"):
                    return refusal(409, "file_refused")
                if r.path.endswith("/fs"):
                    return 200, {"sandbox": "s", "entry": {"path": "/work/big", "kind": "file", "size": 1}}
                if r.method == "GET":
                    return sandbox("running")
                step = r.json["transfer"]
                if step["step"] == "chunk":
                    arrived.set()
                    release.wait(10)
                return 200, {"run": "r", "size": 1, "offset": 0, "data": "", "growing": True, "files": 1}

            async def work(api):
                await call(await api.get("s"))

            server = self.serve(answer=answer)
            began = time.monotonic()
            self.assertIsInstance(self.cancelled(server, work, arrived), asyncio.CancelledError)
            self.assertLess(time.monotonic() - began, 5, "it waited for the steps under way")
            release.set()
            steps = [r.json["transfer"]["step"] for r in server.seen if r.path.endswith("/transfer")]
            # What was on its way can still arrive, and nothing goes out again.
            self.assertLessEqual(len(steps[steps.index("abort"):]), 4)
            self.assertEqual([path.name for path in top.iterdir()], ["big"])
            for thread in threading.enumerate():
                if thread.name.startswith("heaven-copy"):
                    thread.join(5)  # it has done its work and is ending
                    self.assertFalse(thread.is_alive(), thread.name)

    def test_a_copy_that_is_cancelled_while_files_are_replaced_ends_first(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        top = pathlib.Path(folder.name)
        (top / "in").write_bytes(b"data")
        for answers, copy, code in ((True, lambda box: box.upload(top / "in", "out"), None),
                                    (False, lambda box: box.upload(top / "in", "out"), "no_answer"),
                                    (False, lambda box: box.fs.write("out", b"x" * (1024 * 1024 + 1)), "outcome_unknown")):
            arrived, release, commits = threading.Event(), threading.Event(), []

            def answer(r):
                if r.method == "GET":
                    return sandbox("running")
                if r.path.endswith("/fs"):
                    return 200, {"sandbox": "s", "entry": {"path": "/work/out", "kind": "file", "size": 1}}
                if r.json["transfer"]["step"] == "commit":
                    commits.append("sent")
                    arrived.set()
                    release.wait(10 if answers else 1)
                    commits.append("done")
                return 200, {"run": "r", "files": 1}

            async def work(api):
                box = await api.get("s")
                try:
                    await copy(box)
                finally:
                    # Whatever the caller does next cannot meet this copy.
                    commits.append("raised")

            server = self.serve(answer=answer)
            if answers:
                threading.Timer(0.3, release.set).start()
                self.assertIsInstance(self.cancelled(server, work, arrived), asyncio.CancelledError)
                self.assertEqual(commits, ["sent", "done", "raised"])
                self.assertEqual(server.seen[-1].json["transfer"]["step"], "commit")
            else:
                with mock.patch.object(heaven.client, "GRACE", 0.1), mock.patch.object(heaven._folder, "GRACE", 0.1):
                    error = self.cancelled(server, work, arrived)
                self.assertIsInstance(error, HeavenError)
                self.assertEqual((error.code, error.outcome_unknown), (code, True))
                self.assertRegex(str(error), "may have been replaced.* Look at them before|may have been written. Look at the path before")

    def test_loops_that_ended_without_a_close_leave_nothing_behind(self):
        server = self.serve(answer=lambda r: (200, {}))
        client = self.client(server)
        for _ in range(20):
            asyncio.run(client.request("GET", "/v2/a"))
        self.assertLessEqual(len(client._open), 1)
        self.assertEqual(len(server.seen), 20)

    def test_a_time_limit_also_covers_the_wait_for_another_write(self):
        arrived, release, command = threading.Event(), threading.Event(), test_input.Command()

        def answer(r):
            if r.path.endswith("/input"):
                arrived.set()
                release.wait(10)
            return command(r)

        server = self.serve(answer=answer)

        async def main():
            async with self.client(server) as client:
                started = await (await client.sandboxes.get("s")).exec("cat", stdin_open=True, wait=False)
                writing = asyncio.ensure_future(started.write_stdin("a"))
                await asyncio.to_thread(arrived.wait, 10)
                asyncio.get_running_loop().call_later(3, release.set)
                for call in (started.stdin_offset, started.close_stdin, lambda timeout: started.write_stdin("b", timeout=timeout)):
                    with self.assertRaises(SandboxTimeout):
                        await call(timeout=0.1)
                self.assertFalse(release.is_set())
                release.set()
                await writing
                return await started.write_stdin("b")

        self.assertEqual((asyncio.run(main()), command.got), (2, b"ab"))

    def test_copies_share_the_loop_and_take_one_thread_each(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        top = pathlib.Path(folder.name)
        (top / "in").write_bytes(os.urandom(3 * 512 * 1024))
        most = [0]

        def answer(r):
            most[0] = max(most[0], sum(t.name.startswith("heaven-copy") for t in threading.enumerate()))
            return sandbox("running") if r.method == "GET" else (200, {"run": "r", "files": 1})

        server = self.serve(answer=answer)

        async def main():
            async with self.client(server) as client:
                box = await client.sandboxes.get("s")
                return await asyncio.gather(*[box.upload(top / "in", f"out{i}") for i in range(3)])

        self.assertEqual(asyncio.run(main()), [SandboxCopy(1, [], [])] * 3)
        self.assertLessEqual(most[0], 3)

    def test_a_time_limit_of_asyncio_ends_a_wait_and_not_the_command(self):
        server = self.serve(answer=lambda r: sandbox("running") if r.path == "/v2/sandboxes/s" else job("running"))

        async def main():
            async with self.client(server) as client:
                started = await (await client.sandboxes.get("s")).exec("sleep 9", wait=False)
                with self.assertRaises(asyncio.TimeoutError):
                    await asyncio.wait_for(started.wait(), 0.2)
                with self.assertRaises(SandboxTimeout):
                    await started.wait(timeout=3)

        asyncio.run(main())
        self.assertTrue(all("cancel" not in line and "DELETE" not in line for line in server.lines))


class AsyncProxyTest(test_connections.ProxyTest):
    """The same proxy and authorities as the blocking client."""

    def client(self, server, env, **options):
        with mock.patch.dict(os.environ, {"http_proxy": "", "https_proxy": "", "no_proxy": "", **env}):
            made = AsyncHeaven("project-key", **{"base_url": "http://127.0.0.1:%d" % server.port, **options})
        loop = asyncio.new_event_loop()
        self.addCleanup(loop.close)
        self.addCleanup(lambda: loop.run_until_complete(made.close()))
        return Blocked(loop, made)


class AsyncConnectionTest(HeavenTest):
    def test_a_connection_that_the_server_closed_is_replaced_without_doing_anything_twice(self):
        server = self.serve(answer=test_connections.echo, close_idle=True)

        async def main():
            async with AsyncHeaven("k", base_url="http://127.0.0.1:%d" % server.port, max_retries=0) as client:
                for i in range(3):
                    await client.request("POST", "/v2/echo", body={"n": i}, idempotency_key=f"k{i}")
                    await asyncio.to_thread(time.sleep, 0.05)

        asyncio.run(main())
        self.assertEqual([(r.conn, r.key) for r in server.seen], [(0, "k0"), (1, "k1"), (2, "k2")])

    def test_an_answer_that_takes_too_long_is_asked_for_again(self):
        slow = threading.Event()

        def answer(r):
            if not slow.is_set():
                slow.set()
                time.sleep(0.5)
            return 200, {}

        server = self.serve(answer=answer)

        async def main():
            async with AsyncHeaven("k", base_url="http://127.0.0.1:%d" % server.port, timeout=0.2) as client:
                return await client.request("GET", "/v2/echo")

        self.assertEqual(asyncio.run(main()), {})
        self.assertEqual(len(server.seen), 2)


if __name__ == "__main__":
    unittest.main()

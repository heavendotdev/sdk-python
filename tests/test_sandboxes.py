import asyncio
import base64
import threading
import traceback
import unittest

from fake_heaven import DROP, HeavenTest, job, refusal, sandbox

from heaven import HeavenError, SandboxFailed, SandboxTimeout, __version__


class SandboxesTest(HeavenTest):
    def fails(self, call, error=HeavenError, **expected):
        with self.assertRaises(error) as raised:
            call()
        self.assertEqual({k: getattr(raised.exception, k) for k in expected}, expected)
        return raised.exception

    def test_create_sends_what_was_set_and_waits_for_its_own_run(self):
        server = self.serve(sandbox("queued", run="r1"), sandbox("starting", run="r1"), sandbox("running", run="r1"))
        box = server.client().sandboxes.create("web", size="small", stop_after_seconds=60, idle_timeout_seconds=0,
                                               labels={"team": "web"}, budget_micros=5, outbound="off", idempotency_key="k")
        self.assertEqual((box.state, box.created_at), ("running", "2026-12-21T17:20:04Z"))
        self.assertEqual(server.seen[0].json, dict(name="web", size="small", stop_after_seconds=60, idle_timeout_seconds=0,
                                                   labels={"team": "web"}, budget_micros=5, outbound="off"))
        self.assertEqual(server.seen[0].key, "k")
        self.assertEqual(server.lines, ["POST /v2/sandboxes"] + ["GET /v2/runs/r1?wait_seconds=20"] * 2)
        self.assertEqual([r.at - 1000 for r in server.seen], [0, 0, 0.25])

    def test_a_sandbox_that_does_not_start_is_deleted(self):
        def answer(read, delete=sandbox("deleted")):
            return lambda r: read if r.method == "GET" else delete if r.method == "DELETE" else sandbox("queued")

        server = self.serve(answer=answer(sandbox("queued", reason={"code": "waiting_for_capacity", "message": "Heaven has no room."})))
        with self.assertRaisesRegex(SandboxTimeout, "so it was deleted.*Heaven has no room"):
            with server.client().sandboxes.create(timeout=3):
                self.fail("it never ran")
        self.assertEqual(server.lines[-1], "DELETE /v2/sandboxes/s")

        server = self.serve(answer=answer(refusal(403, "permission_missing")))
        self.fails(server.client().sandboxes.create, code="permission_missing", run="r")
        self.assertEqual(server.lines[-1], "DELETE /v2/sandboxes/s")

        denied = refusal(403, "permission_missing")
        server = self.serve(answer=answer(sandbox("queued"), denied))
        error = self.fails(lambda: server.client().sandboxes.create(timeout=1), code="cleanup_failed", run="r")
        self.assertIn("Sandbox s did not start, and deleting it failed", str(error))

    def test_create_deletes_nothing_that_can_hold_work_or_is_already_gone(self):
        # A repeated request answers what became of the first one.
        server = self.serve(sandbox("stopped", reason={"code": "idle", "message": "Nothing used it."}))
        error = self.fails(lambda: server.client().sandboxes.create(idempotency_key="k"), SandboxFailed, state="stopped")
        self.assertEqual(str(error), "Sandbox s is stopped, not running. Nothing used it.")
        self.assertEqual(len(server.seen), 1)

        server = self.serve(sandbox("queued"), sandbox("failed"))
        self.fails(server.client().sandboxes.create, SandboxFailed, state="failed")
        self.assertEqual(len(server.seen), 2)

        server = self.serve(sandbox("queued"))
        self.assertEqual(server.client().sandboxes.create(wait=False).state, "queued")
        self.assertEqual(len(server.seen), 1)

    def repeated(self, change, first, read, **options):
        """A create or fork with a key of the caller's own, whose answer is
        ``first`` and whose run then reads as ``read``."""
        new = {"sandbox": "new", "run": "r1"}

        def answer(r):
            if r.path == "/v2/sandboxes/s":
                return sandbox("stopped")
            if r.method == "DELETE":
                return sandbox("deleted", **new)
            reply = first if r.method == "POST" else read
            return sandbox(reply, **new) if isinstance(reply, str) else reply

        server = self.serve(answer=answer)
        api = server.client().sandboxes
        make = api.create if change == "create" else api.get("s").fork
        return server, lambda: make(idempotency_key="mine", timeout=3, **options)

    def test_a_repeated_key_never_deletes_a_sandbox_that_was_used(self):
        denied = refusal(403, "permission_missing", permission="status")
        for change in ("create", "fork"):
            # What the key made has had a life since, and can hold work.
            for state in ("pausing", "stopping", "deleting"):
                # Once seen in use it stays so, whatever a later answer says.
                for first, read in ((state, state), ("queued", state), ("starting", state), (state, "queued"), (state, "starting")):
                    with self.subTest(change, first=first, then=read):
                        server, call = self.repeated(change, first, read)
                        error = self.fails(call, SandboxTimeout)
                        self.assertEqual((error.handle.id, error.handle.state), ("new", read))
                        self.assertRegex(str(error), "Sandbox new .*was not deleted. It can still run and cost money")
                        self.assertNotIn("DELETE", " ".join(server.lines))
                with self.subTest(change, first=state, then="an error"):
                    server, call = self.repeated(change, state, denied)
                    error = self.fails(call, code="permission_missing", run="r1", sandbox="new")
                    self.assertRegex(str(error), "Sandbox new .*was not deleted. It can still run and cost money")
                    self.assertNotIn("DELETE", " ".join(server.lines))
            for state in ("paused", "stopped", "deleted", "failed", "a state from later"):
                for first in (state, "queued", "stopping"):
                    with self.subTest(change, first=first, ends=state):
                        server, call = self.repeated(change, first, state)
                        error = self.fails(call, SandboxFailed, state=state)
                        self.assertEqual(error.handle.id, "new")
                        self.assertNotIn("DELETE", " ".join(server.lines))
            server, call = self.repeated(change, "running", denied)
            self.assertEqual(call().id, "new")
            self.assertNotIn("DELETE", " ".join(server.lines))

    def test_a_repeated_key_only_deletes_the_sandbox_and_the_run_that_it_began(self):
        for change in ("create", "fork"):
            for other in ({"sandbox": "other"}, {"run": "r2"}, {"run": None}):
                for key in ("mine", None):
                    def answer(r):
                        if r.path == "/v2/sandboxes/s":
                            return sandbox("stopped")
                        if r.method == "DELETE":
                            return sandbox("deleted", sandbox="new", run="r1")
                        return sandbox("queued", **{"sandbox": "new", "run": "r1", **(other if r.method == "GET" else {})})

                    with self.subTest(change, then=other, key=key):
                        server = self.serve(answer=answer)
                        api = server.client().sandboxes
                        make = api.create if change == "create" else api.get("s").fork
                        self.fails(lambda: make(idempotency_key=key, timeout=2), SandboxTimeout)
                        # Nobody else can know a key that the SDK made.
                        self.assertEqual([r.path for r in server.seen if r.method == "DELETE"], [] if key else ["/v2/sandboxes/new"])

    def test_a_new_sandbox_that_is_waited_for_must_have_a_run(self):
        # Heaven always names the run that a create or fork began.
        makes = {"create": lambda api, **o: api.create("web", **o), "fork": lambda api, **o: api.get("s").fork("web", **o),
                 "get_or_create": lambda api, **o: api.get_or_create("web", **o)}
        for name, make in makes.items():
            for key in ("mine", None):
                for state in ("queued", "starting"):
                    def answer(r):
                        if r.method == "GET":
                            return sandbox("stopped") if r.path == "/v2/sandboxes/s" else refusal(404, "not_found")
                        return sandbox("deleted" if r.method == "DELETE" else state, sandbox="sb_1", run=None)

                    with self.subTest(name, key=key, state=state):
                        server = self.serve(answer=answer)
                        error = self.fails(lambda: make(server.client().sandboxes, idempotency_key=key), code="no_answer")
                        self.assertIn("does not say which run of sandbox sb_1", str(error))
                        self.assertEqual({error.idempotency_key}, {r.key for r in server.seen if r.method == "POST"})
                        self.assertEqual(error.idempotency_key, key or error.idempotency_key)
                        self.assertIn(f"with idempotency key {error.idempotency_key} to find out", str(error))
                        # The key finds what was made, also one that the SDK chose. Until then nothing is deleted.
                        self.assertEqual([r.method for r in server.seen if r.method != "GET"], ["POST"])
                        self.assertEqual((error.sandbox, error.outcome_unknown), ("sb_1", True))
                        # Without a wait, its ID is all it takes.
                        make(server.client().sandboxes, idempotency_key=key, wait=False)
                        self.assertNotIn("sb_1", " ".join(line for line in server.lines if line.startswith("GET")))

    def test_a_first_start_that_nobody_got_is_deleted_whoever_made_the_key(self):
        denied = refusal(403, "permission_missing", permission="status")
        for change in ("create", "fork"):
            for first in ("queued", "starting"):
                for read, error, expected in (("queued", SandboxTimeout, {}), ("starting", SandboxTimeout, {}),
                                              (denied, HeavenError, {"code": "permission_missing", "run": "r1"})):
                    with self.subTest(change, first=first, then=read):
                        server, call = self.repeated(change, first, read)
                        self.fails(call, error, **expected)
                        self.assertEqual([r.line for r in server.seen if r.method == "DELETE"], ["DELETE /v2/sandboxes/new"])

    def test_cancelling_a_repeated_create_leaves_a_sandbox_that_was_used(self):
        for held in ("POST", "GET"):
            for state in ("queued", "starting", "pausing", "stopping", "deleting", *(("running", "paused") if held == "POST" else ())):
                arrived, release = threading.Event(), threading.Event()

                def answer(r):
                    if r.method == held:
                        arrived.set()
                        release.wait(5)
                    return sandbox("deleted" if r.method == "DELETE" else state)

                server = self.serve(answer=answer)

                async def main():
                    task = asyncio.ensure_future(server.client().sandboxes.create_async(idempotency_key="mine"))
                    await asyncio.to_thread(arrived.wait, 5)
                    task.cancel()
                    release.set()
                    with self.assertRaises(asyncio.CancelledError):
                        await task

                with self.subTest(held=held, state=state):
                    asyncio.run(main())
                    self.assertEqual([r.path for r in server.seen if r.method == "DELETE"],
                                     ["/v2/sandboxes/s"] if state in ("queued", "starting") else [])

    def test_a_block_whose_sandbox_cannot_be_deleted_names_it_and_keeps_the_first_error(self):
        for reply, cause in ((refusal(403, "permission_missing"), "permission_missing"), (DROP, "no_answer")):
            for first in (None, RuntimeError("block")):
                server = self.serve(answer=lambda r: reply if r.method == "DELETE" else sandbox("running", sandbox="new"))

                def block():
                    with server.client().sandboxes.create():
                        if first:
                            raise first

                with self.subTest(cause, first=first):
                    error = self.fails(block, code="cleanup_failed", sandbox="new", run="r")
                    self.assertIn("Sandbox new ", str(error))
                    self.assertEqual(error.__cause__.code, cause)
                    self.assertIs(error.__context__, first)
                    self.assertEqual("RuntimeError: block" in "".join(traceback.format_exception(None, error, error.__traceback__)),
                                     first is not None)

    def test_a_with_block_deletes_the_sandbox_when_it_raises(self):
        server = self.serve(sandbox("running"), sandbox("deleted"))
        with self.assertRaisesRegex(RuntimeError, "block"):
            with server.client().sandboxes.create():
                raise RuntimeError("block")
        self.assertEqual(server.lines, ["POST /v2/sandboxes", "DELETE /v2/sandboxes/s?wait_seconds=20"])

    def test_cancelling_an_async_create_deletes_the_sandbox(self):
        # Both while the request is on its way and during the wait after it.
        for held, state in (("POST", "running"), ("GET", "queued")):
            arrived, release = threading.Event(), threading.Event()

            def answer(r):
                if r.method == held:
                    arrived.set()
                    release.wait(5)
                return sandbox("deleted" if r.method == "DELETE" else state)

            server = self.serve(answer=answer)

            async def main():
                task = asyncio.ensure_future(server.client().sandboxes.create_async())
                await asyncio.to_thread(arrived.wait, 5)
                task.cancel()
                release.set()
                with self.assertRaises(asyncio.CancelledError):
                    await task

            asyncio.run(main())
            self.assertEqual(server.lines[-1], "DELETE /v2/sandboxes/s")

    def test_each_change_ends_in_its_own_state_or_says_why_not(self):
        why = {"code": "start_failed", "message": "Heaven could not start it."}
        for action, goal, change, body in (
            ("start", "running", lambda box: box.start(stop_after_seconds=60, discard_memory=True),
             {"stop_after_seconds": 60, "discard_memory": True}),
            ("stop", "stopped", lambda box: box.stop(), {}),
            ("pause", "paused", lambda box: box.pause(), {}),
            ("resume", "running", lambda box: box.resume(idle_timeout_seconds=0), {"idle_timeout_seconds": 0}),
            ("fork", "running", lambda box: box.fork("copy"), {"name": "copy", "source_run": "r"}),
        ):
            with self.subTest(action):
                server = self.serve(sandbox("stopped"), sandbox(goal), sandbox("failed", reason=why))
                box = server.client().sandboxes.get("s")
                self.assertEqual(change(box).state, goal)
                self.assertEqual((server.lines[1], server.seen[1].json), (f"POST /v2/sandboxes/s/{action}", body))
                error = self.fails(lambda: change(box), SandboxFailed, code="sandbox_failed", state="failed")
                self.assertEqual(str(error), f"Sandbox s is failed, not {goal}. Heaven could not start it.")
                self.assertEqual(error.handle.reason.code, "start_failed")
        server = self.serve(sandbox("failed"), sandbox("failed"))
        self.assertEqual(server.client().sandboxes.get("s").delete().state, "failed")

    def test_a_wait_that_timed_out_goes_on_from_its_handle(self):
        server = self.serve(sandbox("running"), sandbox("stopping"), sandbox("stopped"))
        box = server.client().sandboxes.get("s")
        error = self.fails(lambda: box.stop(timeout=0), SandboxTimeout)
        self.assertEqual(error.handle.wait().state, "stopped")
        self.assertEqual(server.lines[1:], ["POST /v2/sandboxes/s/stop", "GET /v2/runs/r?wait_seconds=20"])

    def new(self, state, run=None):
        # Its name is not its ID, and a wait must only use the ID.
        return sandbox(state, sandbox="sb_1", name="web", run=run)

    def test_a_sandbox_that_has_no_run_yet_is_waited_for_by_its_id_until_it_has_one(self):
        finds = {"list": lambda api: api.list()[0], "iterate": lambda api: next(iter(api.iterate())), "status": lambda api: api.get("sb_1"),
                 "name": lambda api: api.get("web"), "get_or_create": lambda api: api.get_or_create("web")[0]}
        for name, find in finds.items():
            with self.subTest(name):
                found = self.new("queued")
                server = self.serve((200, {"sandboxes": [found[1]], "next_cursor": None}) if name in ("list", "iterate") else found,
                                    self.new("queued"), self.new("starting", "r1"), self.new("starting", "r1"), self.new("running", "r1"))
                box = find(server.client().sandboxes)
                self.assertEqual((box.id, box.name, box.state, box.run), ("sb_1", "web", "queued", None))
                box = box.wait(timeout=60)
                self.assertEqual((box.id, box.state, box.run), ("sb_1", "running", "r1"))
                self.assertEqual([r.line for r in server.seen[1:]],
                                 ["GET /v2/sandboxes/sb_1?wait_seconds=20"] * 2 + ["GET /v2/runs/r1?wait_seconds=20"] * 2)
                began = server.seen[1].at
                self.assertEqual([r.at - began for r in server.seen[1:]], [0, 0.25, 0.5, 0.75])

    def test_a_wait_without_a_run_ends_in_time_or_with_the_refusal_and_changes_nothing(self):
        for wait_async in (False, True):
            def wait(box, **options):
                return asyncio.run(box.wait_async(**options)) if wait_async else box.wait(**options)

            server = self.serve(answer=lambda r: self.new("queued"))
            box = server.client().sandboxes.get("web")
            began = self.clock.now
            error = self.fails(lambda: wait(box, timeout=3), SandboxTimeout)
            self.assertAlmostEqual(self.clock.now - began, 3)
            self.assertEqual((error.handle.id, error.handle.state, error.handle.run), ("sb_1", "queued", None))
            self.assertEqual({(r.method, r.path) for r in server.seen[1:]}, {("GET", "/v2/sandboxes/sb_1")})
            for before, r in zip(server.seen[1:], server.seen[2:]):
                self.assertGreaterEqual(r.at - before.at, 0.25, "polled too fast")
                self.assertLessEqual(int(r.query.get("wait_seconds", 0)), max(0, 3 - (r.at - began)))
            if not wait_async:
                # The handle goes on from there.
                server.answer = lambda r: self.new("running", "r1")
                self.assertEqual(error.handle.wait().run, "r1")

            for reply, code in ((refusal(403, "permission_missing"), "permission_missing"), (refusal(404, "not_found"), "not_found")):
                server = self.serve(self.new("queued"), reply)
                box = server.client().sandboxes.get("web")
                self.fails(lambda: wait(box), code=code, run=None)
                self.assertEqual([(r.method, r.path) for r in server.seen[1:]], [("GET", "/v2/sandboxes/sb_1")])

    def test_a_change_of_a_sandbox_without_a_run_is_followed_by_its_id_too(self):
        server = self.serve(self.new("queued"), self.new("deleting"), self.new("deleted"))
        self.assertEqual(server.client().sandboxes.get("web").delete().state, "deleted")
        self.assertEqual(server.lines[1:], [f"{method} /v2/sandboxes/sb_1?wait_seconds=20" for method in ("DELETE", "GET")])

    def test_exec_waits_as_long_as_the_command_runs_without_running_it_twice(self):
        def answer(r):
            if r.path == "/v2/sandboxes/s":
                return sandbox("running")
            if r.method == "POST" and len(server.seen) == 2:
                return DROP
            self.clock.now += 20  # held for as long as it was asked to
            if len(server.seen) < 40:
                return job("running")
            return job("finished", exit_code=7, stdout="out\n", stderr="err\n")

        server = self.serve(answer=answer)
        result = server.client().sandboxes.get("s").exec("make", idempotency_key="j")
        self.assertGreater(self.clock.now, 1700, "it gave up early")
        self.assertEqual((result.id, result.exit_code, result.stdout, result.stderr), ("j", 7, "out\n", "err\n"))
        self.assertEqual([(r.line, r.json, r.key) for r in server.seen[1:3]],
                         [("POST /v2/sandboxes/s/exec", {"command": "make", "wait_seconds": 1}, "j")] * 2)
        self.assertEqual(set(server.lines[3:]), {"GET /v2/sandboxes/s/jobs/j?wait_seconds=20"})

    def test_a_time_limit_ends_only_the_wait(self):
        for run in (lambda box: box.exec("sleep 9", timeout=3.5), lambda box: asyncio.run(box.exec_async("sleep 9", timeout=3.5))):
            began = self.clock.now
            server = self.serve(answer=lambda r: sandbox("running") if r.path == "/v2/sandboxes/s" else job("running"))
            box = server.client().sandboxes.get("s")
            error = self.fails(lambda: run(box), SandboxTimeout)
            self.assertEqual(error.handle.state, "running")
            self.assertAlmostEqual(self.clock.now - began, 3.5)
            for before, r in zip(server.seen[1:], server.seen[2:]):
                self.assertGreaterEqual(r.at - before.at, 0.25, "polled too fast")
                hold = int(r.query.get("wait_seconds", 0))
                self.assertTrue(not hold or hold + 1 <= 3.5 - (r.at - began))
            self.assertTrue(all(r.method != "DELETE" and not r.path.endswith("/cancel") for r in server.seen))

    def test_a_command_without_a_result_says_so_and_keeps_its_id(self):
        lost = {"code": "result_lost", "message": "Heaven lost the result of this command."}
        server = self.serve(sandbox("running"), job("unknown", reason=lost), job("running"), refusal(403, "permission_missing"))
        box = server.client().sandboxes.get("s")
        error = self.fails(lambda: box.exec("make"), SandboxFailed, code="job_failed", job="j", state="unknown")
        self.assertEqual(str(error), "Command j has no exit code. Heaven lost the result of this command.")
        self.fails(lambda: box.exec("make"), code="permission_missing", job="j")

    def test_output_that_is_not_text_keeps_its_bytes_and_a_stream_goes_on(self):
        async def follow(started):
            return [chunk async for chunk in started.stream_async("2.0")]

        for read in (lambda started: list(started.stream("2.0")), lambda started: asyncio.run(follow(started))):
            server = self.serve(sandbox("running"), job("running"), job("running", encoding="base64", stdout="/w==", next="3.0"),
                                job("running", next="3.0"), job("finished", stdout="a", stderr="é", next="4.2"),
                                job("finished", stdout="b", next="5.2"), job("finished", next="5.2"))
            chunks = read(server.client().sandboxes.get("s").exec("cmd", wait=False))
            # A finished command can have more output than one answer holds.
            self.assertEqual([c.stdout_raw for c in chunks], [b"\xff", b"a", b"b"])
            self.assertEqual([c.stderr for c in chunks], ["", "é", ""])
            self.assertEqual(server.lines[2:], [f"GET /v2/sandboxes/s/jobs/j/logs?after={after}&wait_seconds=20"
                                                for after in ("2.0", "3.0", "3.0", "4.2", "5.2")])

    def test_live_output_outlasts_a_lost_connection_with_nothing_missing_doubled_or_run_twice(self):
        output = "héllo wörld".encode()
        options = dict(cwd="/work/app", env={"CI": "1"}, stdin=b"\xff")

        async def follow(box, write):
            async def later(text):
                write(text)

            return await box.exec_async("make", on_stdout=later, **options)

        for run in (lambda box, write: box.exec("make", on_stdout=write, **options),
                    lambda box, write: asyncio.run(follow(box, write))):
            lost = [None] * 30

            def answer(r):
                if r.path == "/v2/sandboxes/s":
                    return sandbox("running")
                if r.method == "POST":
                    return job("running")
                at = int(r.query.get("after", "0").split(".")[0])
                if at == 4 and lost:
                    lost.pop()
                    return DROP
                part = output[at:at + 2]  # through the middle of a character
                return job("running" if at + 2 < len(output) else "finished", encoding="base64", next=f"{at + len(part)}.0",
                           stdout=base64.b64encode(part).decode(), stdout_bytes=len(output), exit_code=3)

            server = self.serve(answer=answer)
            live = []
            result = run(server.client().sandboxes.get("s"), live.append)
            self.assertEqual(("".join(live), result.stdout, result.exit_code), ("héllo wörld", "héllo wörld", 3))
            self.assertEqual([r.json for r in server.seen if r.method == "POST"],
                             [{"command": "make", "cwd": "/work/app", "env": {"CI": "1"}, "stdin": "/w==", "encoding": "base64"}])

        # It gives up in the end.
        server = self.serve(answer=lambda r: DROP if "logs" in r.path else sandbox("running") if r.method == "GET" else job("running"))
        box = server.client().sandboxes.get("s")
        began = self.clock.now
        self.fails(lambda: box.exec("make", on_stdout=print), code="no_answer", job="j")
        self.assertGreaterEqual(self.clock.now - began, 300)
        with self.assertRaises(ValueError):
            box.exec("make", wait=False, on_stdout=print)

    def test_a_long_output_is_read_whole_and_a_cancelled_command_is_no_error(self):
        server = self.serve(sandbox("running"), job("finished", stdout="a[...]d", truncated=True),
                            job("finished", stdout="ab", next="2", stdout_bytes=9), job("finished", stdout="cdefghi", next="9", stdout_bytes=9),
                            job("running"), job("running"), job("cancelled"))
        box = server.client().sandboxes.get("s")
        result = box.exec("make")
        self.assertEqual((result.stdout, result.truncated), ("abcdefghi", False))
        self.assertEqual(box.exec("sleep 9", wait=False).cancel(force=True).state, "cancelled")
        self.assertEqual(server.lines[5:], ["POST /v2/sandboxes/s/jobs/j/cancel", "GET /v2/sandboxes/s/jobs/j?wait_seconds=20"])
        self.assertEqual(server.seen[5].json, {"force": True, "wait_seconds": 20})

    def test_list_reads_every_page_and_passes_the_filters_on(self):
        server = self.serve((200, {"sandboxes": [sandbox("running", sandbox="a")[1]], "next_cursor": "more"}),
                            (200, {"sandboxes": [sandbox("paused", sandbox="b")[1]], "next_cursor": None}))
        boxes = server.client().sandboxes.list(state=["running", "paused"], labels={"team": "web", "env": "test"})
        self.assertEqual([(b.id, b.state) for b in boxes], [("a", "running"), ("b", "paused")])
        filters = {"state": "running,paused", "label": "team:web,env:test", "limit": "200"}
        self.assertEqual([r.query for r in server.seen], [filters, {**filters, "cursor": "more"}])

    def test_snapshots_reads_every_page(self):
        a, b = ({"snapshot": name, "state": "ready"} for name in "ab")
        for last in ({"next_cursor": None}, {}):  # A Heaven from before pages has no next_cursor.
            server = self.serve((200, {"snapshots": [a], "next_cursor": "more"}), (200, {"snapshots": [b], **last}))
            self.assertEqual(server.client().sandboxes.snapshots(), [a, b])
            self.assertEqual(server.lines, ["GET /v2/snapshots", "GET /v2/snapshots?cursor=more"])

    def test_a_snapshot_waits_for_the_stop_and_for_the_copy(self):
        uploads = [refusal(409, "snapshot_uploading", retry_after_seconds=1)] * 9 + [(200, {"snapshot": "base", "state": "ready"})]

        def answer(r):
            if r.path == "/v2/runs/r":
                return sandbox("stopped")
            if not r.path.endswith("/snapshots"):
                return sandbox("running" if r.method == "GET" else "stopping")
            return uploads.pop(0) if len(uploads) > 1 else uploads[0]

        server = self.serve(answer=answer)
        stopping = server.client().sandboxes.get("s").stop(wait=False)
        self.assertEqual(stopping.snapshot("base", idempotency_key="pin")["state"], "ready")
        self.assertEqual({(str(r.json), r.key) for r in server.seen[3:]}, {(str({"snapshot": "base", "source_run": "r"}), "pin")})
        uploads[:] = [refusal(409, "snapshot_uploading", retry_after_seconds=1)]
        self.fails(lambda: stopping.snapshot("slow", timeout=20), SandboxTimeout)

    def test_run_batch_bounds_live_sandboxes_keeps_the_order_and_deletes_each_one(self):
        gate = threading.Barrier(2, timeout=5)
        lock = threading.Lock()
        active, counts, creates = set(), [], []

        def answer(r):
            if r.path == "/v2/sandboxes":
                with lock:
                    name = f"s{len(creates)}"
                    creates.append(r.json)
                    active.add(name)
                    counts.append(len(active))
                return sandbox("running", sandbox=name)
            name = r.path.split("/")[3]
            if r.method == "DELETE":
                active.remove(name)
                return sandbox("deleted", sandbox=name)
            if r.json["command"] in ("0", "1"):
                gate.wait()
            return job("finished", exit_code=int(r.json["command"]))

        server = self.serve(answer=answer)
        api = server.client().sandboxes
        with self.assertRaises(ValueError):
            api.run_batch(["0"], max_concurrency=0)
        self.assertEqual(api.run_batch([], max_concurrency=2), [])
        jobs = api.run_batch(["0", "1", "2"], max_concurrency=2, snapshot="ready")
        self.assertEqual([j.exit_code for j in jobs], [0, 1, 2])
        self.assertEqual((max(counts), active, creates), (2, set(), [{"snapshot": "ready"}] * 3))

        # An error starts no more sandboxes.
        server = self.serve(sandbox("running"), refusal(403, "permission_missing"), sandbox("deleted"))
        self.fails(lambda: server.client().sandboxes.run_batch(["first", "skip"], max_concurrency=1), code="permission_missing")
        self.assertEqual([(r.method, r.path) for r in server.seen],
                         [("POST", "/v2/sandboxes"), ("POST", "/v2/sandboxes/s/exec"), ("DELETE", "/v2/sandboxes/s")])

    def test_a_batch_refuses_a_key_that_its_commands_would_share(self):
        # Heaven answers the same key with the same sandbox.
        server = self.serve(answer=lambda r: sandbox({"DELETE": "deleted"}.get(r.method, "running")) if r.path.count("/") < 4 else job("finished"))
        run_batch = server.client().sandboxes.run_batch
        for commands in (["a", "b"], ["a"], []):
            for key in ("mine", ""):
                with self.assertRaisesRegex(ValueError, "idempotency_key.*Nothing was sent"):
                    run_batch(commands, max_concurrency=2, idempotency_key=key)
        self.assertEqual(server.seen, [])
        # None is no key, and each command gets a sandbox of its own.
        self.assertEqual([done.exit_code for done in run_batch(["a", "b"], max_concurrency=2, idempotency_key=None)], [0, 0])
        self.assertEqual(len({r.key for r in server.seen if r.path == "/v2/sandboxes"}), 2)

    def test_a_batch_names_every_sandbox_that_it_could_not_delete(self):
        denied = refusal(403, "permission_missing")

        def batch(commands, kept):
            """Run each command in a sandbox with its name. ``commands`` has
            what each answers, and ``kept`` the ones that cannot go."""
            ready, gone = threading.Event(), threading.Event()

            def answer(r):
                if r.path == "/v2/sandboxes":
                    with lock:
                        made.append(f"s{len(made)}")
                        if len(made) == len(commands):
                            ready.set()
                        return sandbox("running", sandbox=made[-1])
                name = r.path.split("/")[3]
                if r.method == "DELETE":
                    gone.set()
                    return denied if commands[ran[name]][1] else sandbox("deleted", sandbox=name)
                ran[name] = r.json["command"]
                ready.wait(5)  # An error starts no more, so all have to be there.
                if ran[name] == "second":
                    gone.wait(5)  # so the first one fails first
                return commands[ran[name]][0]

            made, ran, lock = [], {}, threading.Lock()
            server = self.serve(answer=answer)
            error = self.fails(lambda: server.client().sandboxes.run_batch(list(commands), max_concurrency=2))
            left = [name for name in made if ran.get(name) in kept]
            return error, left

        done, refused = job("finished"), refusal(409, "wrong_state")
        # The command went well, and only the delete did not.
        error, left = batch({"first": (done, True)}, ["first"])
        self.assertEqual((error.code, [error.sandbox], error.__cause__.code), ("cleanup_failed", left, "permission_missing"))
        # The command failed too.
        error, left = batch({"first": (refused, True)}, ["first"])
        self.assertEqual((error.code, [error.sandbox], error.__context__.code), ("cleanup_failed", left, "wrong_state"))
        # The other command went wrong and left nothing. A sandbox that runs on
        # matters more, whichever came first.
        for commands, kept in (({"first": (refused, False), "second": (done, True)}, "second"),
                               ({"first": (done, True), "second": (refused, False)}, "first")):
            error, left = batch(commands, [kept])
            self.assertEqual((error.code, [error.sandbox]), ("cleanup_failed", left))
            self.assertIn("Refused with wrong_state", "".join(traceback.format_exception(None, error, error.__traceback__)))
        error, left = batch({"first": (refused, True), "second": (done, True)}, ["first", "second"])
        self.assertEqual((error.code, len(left), error.sandbox in left), ("cleanup_failed", 2, True))
        self.assertEqual(sorted(error.details["sandboxes"]), sorted(left))
        for name in left:
            self.assertIn(f"Sandbox {name} ", str(error))
        # Nothing is left, so the first error is the news.
        error, left = batch({"first": (refused, False), "second": (done, False)}, [])
        self.assertEqual(error.code, "wrong_state")

    def test_files_transfers_and_previews_keep_their_bytes_and_fields(self):
        server = self.serve(sandbox("running"), (200, {"bytes": 1}), (200, b"\0hi"), (200, {"run": "r", "size": 2, "offset": 2, "data": "/wA="}),
                            (200, {"name": "p", "revision": 1, "visibility": "link", "url": "https://3000-s.example.com/.heaven/open#secret"}),
                            (200, {"withdrawn": True}),
                            (200, {"previews": [{"name": "q", "visibility": "private",
                                                 "url": "https://heaven.dev/v1/sandbox/open?host=8080-s.example.com"}]}),
                            sandbox("running", idle_timeout_seconds=0))
        box = server.client().sandboxes.get("s")
        path = "/a b&path=/etc?x#y"
        self.assertEqual(box.write_file(path, b"\xff"), 1)
        self.assertEqual((server.seen[1].body, server.seen[1].query, server.seen[1].headers["content-type"]),
                         (b"\xff", {"path": path}, "application/octet-stream"))
        self.assertEqual(box.read_file(path), b"\0hi")
        step = {"id": "t", "direction": "download", "step": "chunk", "path": "/work/a"}
        self.assertEqual(box.transfer(step, run="r", data=b"\1")["data"], b"\xff\0")
        self.assertEqual(server.seen[3].json, {"transfer": step, "run": "r", "data": "AQ=="})
        preview = box.preview(3000, visibility="link", expires_in_seconds=60)
        self.assertEqual(server.seen[4].json, {"port": 3000, "visibility": "link", "expires_in_seconds": 60})
        self.assertTrue(box.withdraw(preview["name"], preview["revision"]))
        self.assertEqual(server.lines[5], "POST /v2/sandboxes/s/previews/withdraw")
        # A program does not go through the page that signs people in.
        self.assertEqual((preview["origin"], box.previews()[0]["origin"]), ("https://3000-s.example.com", "https://8080-s.example.com"))
        self.assertEqual(server.client().preview_headers(), {"Heaven-Api-Key": "project-key", "User-Agent": "heaven-python/" + __version__})
        self.assertEqual(box.update(idle_timeout_seconds=0).status["idle_timeout_seconds"], 0)
        self.assertEqual((server.lines[7], server.seen[7].json), ("PATCH /v2/sandboxes/s", {"idle_timeout_seconds": 0}))

    def test_a_file_that_is_too_large_is_refused_before_it_is_sent(self):
        # Heaven refuses it before it has read it all, and the refusal is
        # lost when the connection closes during the upload.
        server = self.serve(sandbox("running"), (200, {"bytes": 1 << 20}))
        box = server.client().sandboxes.get("s")
        self.assertEqual(box.write_file("/work/a", b"x" * (1 << 20)), 1 << 20)
        for data in (b"x" * ((1 << 20) + 1), "\u00e9" * (1 << 19) + "x", b"x" * (10 << 20)):
            error = self.fails(lambda: box.write_file("/work/a", data), code="too_large")
            self.assertIn("upload", error.message)
        self.assertEqual(len(server.seen), 2)

    def test_a_name_that_could_change_the_address_is_refused_before_anything_is_sent(self):
        server = self.serve(sandbox("running"))
        api = server.client().sandboxes
        box = api.get("s")
        for bad in ("", "../x", "a/b", "..", "https://evil.example", "a?b", "a#b", "a%2fb", "é", "x" * 65, "a\n"):
            for call in (api.get, api.get_run, api.delete_snapshot, box.result, box.logs):
                with self.assertRaises(ValueError, msg=bad):
                    call(bad)
            if bad:
                with self.assertRaises(ValueError):
                    box.exec("true", idempotency_key=bad)
        self.assertEqual(len(server.seen), 1)


if __name__ == "__main__":
    unittest.main()

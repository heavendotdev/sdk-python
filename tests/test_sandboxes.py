import asyncio
import base64
import threading
import unittest

from fake_heaven import DROP, HeavenTest, job, refusal, sandbox

from heaven import HeavenError, SandboxFailed, SandboxTimeout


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
        self.assertEqual(server.client().preview_headers(), {"Heaven-Api-Key": "project-key"})
        self.assertEqual(box.update(idle_timeout_seconds=0).status["idle_timeout_seconds"], 0)
        self.assertEqual((server.lines[7], server.seen[7].json), ("PATCH /v2/sandboxes/s", {"idle_timeout_seconds": 0}))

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

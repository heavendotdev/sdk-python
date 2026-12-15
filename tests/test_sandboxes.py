import asyncio
import pathlib
import sys
import threading
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "src"))
from fake_heaven import DROP, FakeHeaven
from heaven import Heaven, HeavenError, DeniedError, Sandbox, SandboxFailed, SandboxTimeout


RUNNING = dict(sandbox="s", ticket="t", phase="running", pending=False)
QUEUED = dict(RUNNING, phase="queued", pending=True)
CLOSED = dict(RUNNING, phase="closed", outcome="destroyed")
STOPPED = dict(RUNNING, phase="closed", outcome="suspended", persistence="files")
SUSPENDED = dict(STOPPED, persistence="memory")
UNSAVED = {k: v for k, v in STOPPED.items() if k != "persistence"}
JOB = dict(sandbox="s", job="j", pending=True)


def project(server):
    return Heaven(api_key="test-project", base_url=server.url).sandboxes


class SandboxesTest(unittest.TestCase):
    def test_stream_binary_resume_and_async(self):
        with FakeHeaven([(200, RUNNING), (202, JOB),
                         (200, dict(output="/w==", next=3, pending=True)),
                         (200, dict(output="", next=3, pending=True)),
                         (200, dict(output="YQ==", next=4, pending=False, exit_code=7)),
                         (200, dict(output="YQ==", next=4, pending=False)),
                         (200, dict(output="YQ==", next=3, pending=False))]) as server:
            job = project(server).connect("s").exec("cmd", wait=False, request_id="j")
            self.assertEqual(list(job.stream(2)), [bytes([255]), b"a"])
            async def follow():
                return [part async for part in job.stream_async(3)]
            self.assertEqual(asyncio.run(follow()), [b"a"])
            with self.assertRaises(SandboxFailed):
                list(job.stream(3))
            self.assertEqual([r.query["offset"] for r in server.seen[2:]], [["2"], ["3"], ["3"], ["3"], ["3"]])
            self.assertTrue(all(r.path.endswith("/jobs/j/logs") for r in server.seen[2:]))

    def test_batch_bound_and_order(self):
        gate = threading.Barrier(2, timeout=5)
        lock = threading.Lock()
        active = set()
        counts = []
        creates = []

        def answer(req):
            if req.path == "/v1/sandboxes":
                with lock:
                    name = "s" + str(len(creates))
                    creates.append(req.json)
                    active.add(name)
                    counts.append(len(active))
                return 200, dict(RUNNING, sandbox=name)
            name = req.path.split("/")[3]
            if req.method == "DELETE":
                with lock:
                    active.remove(name)
                return 200, dict(CLOSED, sandbox=name)
            if req.json["command"] in ("0", "1"):
                gate.wait()
            return 200, dict(job=req.json["job"], pending=False, exit_code=int(req.json["command"]))

        with FakeHeaven(default=answer) as server:
            api = project(server)
            with self.assertRaises(ValueError):
                api.run_batch(["0"], max_concurrency=0, seconds=30)
            self.assertEqual(api.run_batch([], max_concurrency=1, seconds=30), [])
            jobs = api.run_batch(["0", "1", "2"], max_concurrency=2, snapshot="ready", seconds=30)
            self.assertEqual([j.exit_code for j in jobs], [0, 1, 2])
            self.assertEqual(max(counts), 2)
            self.assertFalse(active)
            self.assertEqual(creates, [dict(snapshot="ready", seconds=30)] * 3)
            self.assertEqual(len(set(r.headers["idempotency-key"] for r in server.seen)), 9)

    def test_batch_errors_and_cancel_race(self):
        denied = 403, {"error": "denied", "code": "forbidden"}
        for replies, paths in [
            ([(200, RUNNING), denied, (200, CLOSED)], ["s/exec", "sandboxes/s"]),
            ([(202, QUEUED), denied, (200, CLOSED)], ["sandbox-tickets/t", "t/cancel"]),
            ([(202, QUEUED), denied, (409, {"error": "conflict", "code": "conflict"}), (200, RUNNING), (200, CLOSED)],
             ["sandbox-tickets/t", "t/cancel", "sandbox-tickets/t", "sandboxes/s"]),
        ]:
            with FakeHeaven(replies) as server:
                with self.assertRaises(DeniedError):
                    project(server).run_batch(["first", "skip"], max_concurrency=1, seconds=30)
                self.assertEqual(["/".join(r.path.split("/")[-2:]) for r in server.seen[1:]], paths)

    def test_lifetime_budget(self):
        with FakeHeaven([(200, RUNNING), (200, RUNNING)]) as server:
            project(server).create(seconds=60, budget_micros=10000)
            asyncio.run(project(server).create_async(seconds=60, budget_micros=10000))
            for request in server.seen:
                self.assertEqual(request.json, dict(seconds=60, budget_micros=10000))

    def test_reconnect_cancel_timeout_and_error(self):
        with FakeHeaven([(202, QUEUED), (200, QUEUED), (200, CLOSED),
                         (403, {"error": "wrong project", "code": "forbidden"}), (200, CLOSED)]) as server:
            api = project(server)
            with self.assertRaises(SandboxTimeout) as ex:
                api.create("demo", size="small", seconds=60, timeout=0, nested=True, idle_seconds=30, on_idle="files",
                           template="a" * 64, template_digest="b" * 64)
            first = server.seen[0]
            self.assertEqual((first.method, first.path), ("POST", "/v1/sandboxes"))
            self.assertEqual(first.json, dict(name="demo", size="small", seconds=60, nested=True, idle_seconds=30, on_idle="files",
                                              template="a" * 64, template_digest="b" * 64))
            self.assertEqual(first.headers["authorization"], "Bearer test-project")
            self.assertEqual(len(server.seen), 1)
            box = api.ticket(ex.exception.handle.ticket)
            self.assertEqual((server.seen[1].path, server.seen[1].query), ("/v1/sandbox-tickets/t", {}))
            box.cancel(request_id="cancel-1")
            cancel = server.seen[2]
            self.assertEqual((cancel.method, cancel.path, cancel.json), ("POST", "/v1/sandbox-tickets/t/cancel", {}))
            self.assertEqual(cancel.headers["idempotency-key"], "cancel-1")
            with self.assertRaises(DeniedError):
                api.connect("other")
            self.assertEqual(server.seen[3].path, "/v1/sandboxes/other")
            with self.assertRaises(HeavenError):
                api.create()

    def test_jobs_files_previews_and_cleanup(self):
        with FakeHeaven([(202, QUEUED), (200, RUNNING), (200, DROP), (202, JOB),
                         (200, dict(JOB, pending=False, exit_code=7, output="b2sK")),
                         (200, dict(output="/w==", next=2, pending=False)),
                         (200, {"bytes": 1}), (200, b"\xff"), (200, {"name": "demo", "revision": 1}),
                         (200, {"withdrawn": True}), (200, CLOSED)]) as server:
            with self.assertRaisesRegex(ValueError, "callback"):
                with project(server).create() as box:
                    job = box.exec("cmd", wait=False, request_id="j")
                    result = box.result(job.job)
                    self.assertEqual((result.exit_code, result.text), (7, "ok\n"))
                    self.assertEqual(box.logs(job.job, 1)["output"], b"\xff")
                    self.assertEqual(box.write_file("/a b", b"\xff"), 1)
                    self.assertEqual(box.read_file("/a b"), b"\xff")
                    preview = box.preview(3000)
                    self.assertTrue(box.withdraw(preview["name"], preview["revision"]))
                    raise ValueError("callback")
            requests = server.seen
            self.assertEqual(requests[1].path, "/v1/sandbox-tickets/t")
            self.assertEqual((requests[2].path, requests[2].json), ("/v1/sandboxes/s/exec", {"command": "cmd", "job": "j"}))
            self.assertEqual(requests[2].body, requests[3].body)
            self.assertEqual([r.headers["idempotency-key"] for r in requests[2:4]], ["j", "j"])
            self.assertEqual((requests[4].path, requests[4].query), ("/v1/sandboxes/s/jobs/j", {}))
            self.assertEqual((requests[5].path, requests[5].query), ("/v1/sandboxes/s/jobs/j/logs", {"offset": ["1"]}))
            self.assertEqual((requests[6].method, requests[6].path), ("POST", "/v1/sandboxes/s/files"))
            self.assertEqual(requests[6].body, b"\xff")
            self.assertEqual(requests[6].headers["content-type"], "application/octet-stream")
            self.assertEqual((requests[7].method, requests[7].path), ("GET", "/v1/sandboxes/s/files"))
            self.assertEqual(requests[7].query, {"path": ["/a b"]})
            self.assertEqual((requests[8].path, requests[8].json), ("/v1/sandboxes/s/previews", {"port": 3000, "visibility": "private"}))
            self.assertEqual((requests[9].path, requests[9].json), ("/v1/sandboxes/s/previews/withdraw", {"name": "demo", "revision": 1}))
            cleanup = requests[-1]
            self.assertEqual((cleanup.method, cleanup.path, cleanup.body), ("DELETE", "/v1/sandboxes/s", b""))
            self.assertIn("idempotency-key", cleanup.headers)
            self.assertNotIn("content-type", cleanup.headers)

    def test_project_storage_and_automatic_job_id(self):
        storage = {"storage": {"save": "save", "quote": "price", "maximum": 20}}
        with FakeHeaven([(200, {"selected": "p"}), (200, {"available": 5}), (200, RUNNING),
                         (200, storage), (200, storage), (200, storage),
                         (200, DROP), (202, JOB)]) as server:
            api = project(server)
            self.assertEqual(api.project()["selected"], "p")
            self.assertEqual(api.wallet()["available"], 5)
            box = api.connect("s")
            self.assertEqual(box.storage("save")["storage"]["save"], "save")
            quote = box.quote(90)["storage"]
            self.assertEqual(quote["maximum"], 20)
            box.extend(quote["quote"], request_id="extend-1")
            box.exec("true", wait=False)
            requests = server.seen
            self.assertEqual([r.path for r in requests[:3]], ["/v1/project/", "/v1/project/wallet", "/v1/sandboxes/s"])
            self.assertEqual((requests[3].path, requests[3].query), ("/v1/sandboxes/s/storage", {"save": ["save"]}))
            self.assertEqual((requests[4].path, requests[4].json), ("/v1/sandboxes/s/storage/quote", {"seconds": 90}))
            self.assertEqual((requests[5].path, requests[5].json), ("/v1/sandboxes/s/storage/extend", {"quote": "price"}))
            self.assertEqual(requests[5].headers["idempotency-key"], "extend-1")
            self.assertEqual(requests[6].json, requests[7].json)
            for r in requests[6:]:
                self.assertEqual(r.json["job"], r.headers["idempotency-key"])

    def test_async(self):
        async def run(api):
            async with await api.create_async() as box:
                result = await box.exec_async("cmd")
                self.assertEqual(result.output, b"ok\n")
        with FakeHeaven([(200, RUNNING), (202, JOB), (200, dict(JOB, pending=False, exit_code=0, output="b2sK")),
                         (200, CLOSED)]) as server:
            asyncio.run(run(project(server)))
            self.assertEqual((server.seen[-1].method, server.seen[-1].path), ("DELETE", "/v1/sandboxes/s"))
            self.assertEqual(server.seen[-1].body, b"")

    def test_poll_refusal_keeps_accepted_ids_and_list_creation_time(self):
        denied = (403, {"error": "cannot poll", "code": "forbidden"})
        created = "2026-12-13T10:01:00Z"
        with FakeHeaven([(202, QUEUED), denied, (200, RUNNING), (202, JOB), denied,
                         (200, dict(JOB, pending=False, exit_code=7)),
                         (200, {"sandboxes": [dict(RUNNING, created_at=created, persistence="files")]})]) as server:
            api = project(server)
            with self.assertRaises(DeniedError) as lifecycle:
                api.create()
            self.assertEqual(lifecycle.exception.operation_id, "t")
            self.assertEqual(lifecycle.exception.status, 403)
            box = api.ticket(lifecycle.exception.operation_id)
            self.assertIsNone(box.created_at)
            with self.assertRaises(DeniedError) as command:
                asyncio.run(box.exec_async("cmd"))
            self.assertEqual(command.exception.operation_id, "j")
            self.assertEqual(box.result(command.exception.operation_id).exit_code, 7)
            listed = api.list()[0]
            self.assertEqual((listed.created_at, listed.persistence), (created, "files"))
            self.assertEqual([r.method for r in server.seen], ["POST", "GET", "GET", "POST", "GET", "GET", "GET"])
            self.assertEqual(server.seen[-1].path, "/v1/sandboxes")

    def test_snapshot_after_verified_backup(self):
        saved = dict(snapshots=[dict(snapshot="ready", phase="ready")])
        with FakeHeaven([(200, RUNNING), (202, dict(QUEUED, phase="stopping")), (200, dict(STOPPED, checkpoint="local")),
                         (200, dict(STOPPED, checkpoint="durable")), (200, saved)]) as server:
            box = project(server).connect("s").stop(wait=False)
            receipt = box.snapshot("ready", request_id="pin", wait_for_durable=True)
            self.assertEqual(receipt["phase"], "ready")
            self.assertEqual([r.path for r in server.seen[2:4]], ["/v1/sandbox-tickets/t"] * 2)
            self.assertEqual(server.seen[-1].json, dict(snapshot="ready", source_ticket="t"))
            self.assertEqual(server.seen[-1].headers["idempotency-key"], "pin")

    def test_never_snapshot_an_unverified_or_changed_save(self):
        local = dict(SUSPENDED, checkpoint="local")
        for reply in [dict(local, checkpoint=c) for c in ("expired", "blocked", "historical")] + [
                dict(local, ticket="other", checkpoint="durable"), dict(local, sandbox="other", checkpoint="durable")]:
            with FakeHeaven([(200, local), (200, reply)]) as server:
                box = project(server).connect("s")
                with self.assertRaises(SandboxTimeout):
                    box.wait_durable(0)
                with self.assertRaises(SandboxFailed):
                    box.snapshot("ready", wait_for_durable=True)
                self.assertEqual([r.method for r in server.seen], ["GET", "GET"])

    def test_named_disk_snapshot(self):
        saved = {"snapshots": [{"snapshot": "base", "phase": "ready"}]}
        deleted = {"snapshots": [{"snapshot": "base", "phase": "deleted"}]}
        with FakeHeaven([(200, STOPPED), (200, saved), (200, saved), (200, RUNNING), (200, deleted)]) as server:
            api = project(server)
            self.assertEqual(api.connect("s").snapshot("base"), saved["snapshots"][0])
            self.assertEqual(api.snapshots(), saved["snapshots"])
            api.create(snapshot="base")
            self.assertEqual(api.delete_snapshot("base")["phase"], "deleted")
            self.assertEqual(server.seen[1].json, {"snapshot": "base", "source_ticket": "t"})
            self.assertEqual(server.seen[3].json, {"snapshot": "base"})
            self.assertEqual((server.seen[4].method, server.seen[4].path), ("DELETE", "/v1/snapshots/base"))

    def test_fork_pins_the_stopped_ticket(self):
        with FakeHeaven([(200, STOPPED), (200, dict(RUNNING, sandbox="copy", ticket="u"))]) as server:
            source = project(server).connect("s")
            child = source.fork(name="child", request_id="op")
            self.assertEqual((source.id, child.id), ("s", "copy"))
            req = server.seen[-1]
            self.assertEqual((req.method, req.path), ("POST", "/v1/sandboxes/s/fork"))
            self.assertEqual(req.json, {"name": "child", "source_ticket": "t"})

    def test_lifecycle_routes_bodies_and_detached_waits(self):
        saved = dict(RUNNING, phase="suspended", persistence="memory")
        with FakeHeaven([(200, RUNNING), (202, QUEUED), (200, STOPPED), (200, RUNNING),
                         (202, QUEUED), (200, SUSPENDED), (200, saved), (200, RUNNING),
                         (200, CLOSED), (200, CLOSED)]) as server:
            api = project(server)
            box = api.connect("s")
            handle = box.stop(wait=False, request_id="stop-1")
            self.assertTrue(handle.pending)
            self.assertEqual(len(server.seen), 2)
            stopped = handle.wait()
            self.assertEqual((stopped.phase, stopped.status["outcome"], stopped.persistence), ("closed", "suspended", "files"))
            self.assertEqual(box.start(seconds=60).phase, "running")
            self.assertEqual(box.suspend().persistence, "memory")
            reconnected = api.connect("s")
            self.assertEqual((reconnected.phase, reconnected.persistence), ("suspended", "memory"))
            reconnected.resume(size="small", seconds=120)
            self.assertEqual(box.delete(request_id="delete-1").status["outcome"], "destroyed")
            box.destroy(request_id="delete-1")
            self.assertEqual([(r.method, r.path, r.json) for r in server.seen], [
                ("GET", "/v1/sandboxes/s", None),
                ("POST", "/v1/sandboxes/s/stop", {}),
                ("GET", "/v1/sandbox-tickets/t", None),
                ("POST", "/v1/sandboxes/s/start", {"seconds": 60}),
                ("POST", "/v1/sandboxes/s/suspend", {}),
                ("GET", "/v1/sandbox-tickets/t", None),
                ("GET", "/v1/sandboxes/s", None),
                ("POST", "/v1/sandboxes/s/resume", {"size": "small", "seconds": 120}),
                ("DELETE", "/v1/sandboxes/s", None),
                ("DELETE", "/v1/sandboxes/s", None),
            ])
            self.assertEqual(server.seen[1].headers["idempotency-key"], "stop-1")
            self.assertEqual([r.headers["idempotency-key"] for r in server.seen[8:]], ["delete-1", "delete-1"])
            for r in server.seen:
                self.assertEqual("idempotency-key" in r.headers, r.method != "GET", r.path)
                self.assertEqual(r.query, {}, r.path)

    def test_completed_save_must_match_persistence(self):
        cases = [("stop", dict(SUSPENDED)), ("stop", UNSAVED), ("suspend", STOPPED), ("suspend", UNSAVED)]
        for action, final in cases:
            with self.subTest(action=action, persistence=final.get("persistence")), \
                    FakeHeaven([(202, QUEUED), (200, final)]) as server:
                with self.assertRaises(SandboxFailed) as failed:
                    getattr(Sandbox(project(server), RUNNING), action)()
                error = failed.exception
                self.assertEqual((error.kind, error.operation_id), ("sandbox_failed", "t"))
                self.assertIn("ticket t", error.message)
                self.assertEqual(error.handle.persistence, final.get("persistence"))
                self.assertEqual([r.method for r in server.seen], ["POST", "GET"])
        # A save already finished in the accepted answer is checked without another request.
        with FakeHeaven([(200, STOPPED)]) as server:
            with self.assertRaises(SandboxFailed):
                Sandbox(project(server), RUNNING).suspend()
            self.assertEqual(len(server.seen), 1)
        # A timed-out wait's handle keeps the requested save.
        with FakeHeaven([(202, QUEUED), (200, STOPPED)]) as server:
            with self.assertRaises(SandboxTimeout) as timed_out:
                Sandbox(project(server), RUNNING).suspend(timeout=0)
            with self.assertRaises(SandboxFailed):
                timed_out.exception.handle.wait()
            self.assertEqual([(r.method, r.path) for r in server.seen],
                             [("POST", "/v1/sandboxes/s/suspend"), ("GET", "/v1/sandbox-tickets/t")])

    def test_dynamic_path_segments_are_validated(self):
        bad = ["", "a/b", "..", "../x", "x" * 65, "é", "a b", "a\n", "https://evil.example", "a?b", "a%2Fb"]
        with FakeHeaven([(200, dict(RUNNING, sandbox="Az09_-" * 10 + "abcd"))]) as server:
            api = project(server)
            box = Sandbox(api, RUNNING)
            for value in bad:
                calls = [lambda: api.connect(value), lambda: api.ticket(value), lambda: box.result(value),
                         lambda: box.logs(value), lambda: Sandbox(api, dict(RUNNING, sandbox=value)).delete(),
                         lambda: Sandbox(api, dict(QUEUED, ticket=value)).cancel()]
                if value:
                    calls.append(lambda: box.exec("true", request_id=value))
                for call in calls:
                    with self.subTest(value=value), self.assertRaises(ValueError):
                        call()
            self.assertEqual(server.seen, [])
            longest = "Az09_-" * 10 + "abcd"
            self.assertEqual(api.connect(longest).id, longest)
            self.assertEqual(server.seen[0].path, "/v1/sandboxes/" + longest)


if __name__ == "__main__":
    unittest.main()

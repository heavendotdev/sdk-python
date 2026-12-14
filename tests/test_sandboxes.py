import asyncio
import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "src"))
from fake_heaven import DROP, FakeHeaven
from heaven import Heaven, HeavenError, DeniedError, SandboxTimeout


RUNNING = dict(sandbox="s", ticket="t", phase="running", pending=False)
QUEUED = dict(RUNNING, phase="queued", pending=True)
CLOSED = dict(RUNNING, phase="closed", outcome="destroyed")
JOB = dict(sandbox="s", job="j", pending=True)


def project(server):
    return Heaven(api_key="test-project", base_url=server.url).sandboxes


class SandboxesTest(unittest.TestCase):
    def test_reconnect_cancel_timeout_and_error(self):
        with FakeHeaven([(202, QUEUED), (200, QUEUED), (200, CLOSED),
                         (403, {"error": "wrong project", "code": "forbidden"}), (200, CLOSED)]) as server:
            api = project(server)
            with self.assertRaises(SandboxTimeout) as ex:
                api.create("demo", size="small", seconds=60, timeout=0)
            first = server.seen[0]
            self.assertEqual(first.path, "/v1/sandbox/create")
            self.assertEqual(first.json, dict(name="demo", size="small", seconds=60))
            self.assertEqual(first.headers["authorization"], "Bearer test-project")
            box = api.ticket(ex.exception.handle.ticket)
            self.assertEqual(server.seen[1].query, {"ticket": ["t"]})
            box.cancel()
            self.assertEqual(server.seen[2].json, dict(action="cancel", ticket="t"))
            with self.assertRaises(DeniedError):
                api.connect("other")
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
            self.assertEqual(requests[2].body, requests[3].body)
            self.assertEqual([r.headers["idempotency-key"] for r in requests[2:4]], ["j", "j"])
            self.assertEqual(requests[4].query, {"sandbox": ["s"], "job": ["j"]})
            self.assertEqual(requests[5].query["offset"], ["1"])
            self.assertEqual(requests[6].body, b"\xff")
            self.assertEqual(requests[7].query["path"], ["/a b"])
            self.assertEqual(requests[8].json["visibility"], "private")
            self.assertEqual(requests[-1].path, "/v1/sandbox/delete")

    def test_project_storage_and_automatic_job_id(self):
        storage = {"storage": {"save": "save", "quote": "price", "maximum": 20}}
        with FakeHeaven([(200, {"selected": "p"}), (200, RUNNING),
                         (200, storage), (200, storage), (200, storage),
                         (200, DROP), (202, JOB)]) as server:
            api = project(server)
            self.assertEqual(api.project()["selected"], "p")
            box = api.connect("s")
            self.assertEqual(box.storage("save")["storage"]["save"], "save")
            quote = box.quote(90)["storage"]
            self.assertEqual(quote["maximum"], 20)
            box.extend(quote["quote"], request_id="extend-1")
            box.exec("true", wait=False)
            requests = server.seen
            self.assertEqual(requests[2].query["save"], ["save"])
            self.assertEqual(requests[3].json, {"sandbox": "s", "seconds": 90})
            self.assertEqual(requests[4].json, {"sandbox": "s", "quote": "price"})
            self.assertEqual(requests[4].headers["idempotency-key"], "extend-1")
            self.assertEqual(requests[5].json, requests[6].json)
            for r in requests[5:]:
                self.assertEqual(r.json["job"], r.headers["idempotency-key"])

    def test_async(self):
        async def run(api):
            async with await api.create_async() as box:
                result = await box.exec_async("cmd")
                self.assertEqual(result.output, b"ok\n")
        with FakeHeaven([(200, RUNNING), (202, JOB), (200, dict(JOB, pending=False, exit_code=0, output="b2sK")),
                         (200, CLOSED)]) as server:
            asyncio.run(run(project(server)))
            self.assertEqual(server.seen[-1].json, {"sandbox": "s"})

    def test_poll_refusal_keeps_accepted_ids_and_list_creation_time(self):
        denied = (403, {"error": "cannot poll", "code": "forbidden"})
        created = "2026-12-13T10:01:00Z"
        with FakeHeaven([(202, QUEUED), denied, (200, RUNNING), (202, JOB), denied,
                         (200, dict(JOB, pending=False, exit_code=7)),
                         (200, {"sandboxes": [dict(RUNNING, created_at=created)]})]) as server:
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
            self.assertEqual(api.list()[0].created_at, created)
            self.assertEqual([r.method for r in server.seen], ["POST", "GET", "GET", "POST", "GET", "GET", "GET"])

"""``box.jobs``, and the time limit of a command."""
import asyncio
import unittest

from fake_heaven import HeavenTest, job, refusal, sandbox

from heaven import HeavenError, SandboxFailed, SandboxJobSummary


def summary(name, expired=False):
    return {"job": name, "submitted_at": "2026-12-23T10:00:00Z", "expired": expired}


class JobsTest(HeavenTest):
    def test_the_list_reads_the_next_page_only_when_it_is_needed(self):
        server = self.serve(sandbox("stopped"), (200, {"sandbox": "s", "jobs": [summary("b")], "next_cursor": "1"}),
                            (200, {"sandbox": "s", "jobs": [{**summary("a", True), "new": 1}], "next_cursor": None}))
        found = iter(server.client().sandboxes.get("s").jobs.list())
        self.assertEqual(len(server.seen), 1)
        self.assertEqual(next(found), SandboxJobSummary(id="b", submitted_at="2026-12-23T10:00:00Z", expired=False))
        self.assertEqual(server.lines[1:], ["GET /v2/sandboxes/s/jobs?limit=200"])
        self.assertEqual([*found], [SandboxJobSummary("a", "2026-12-23T10:00:00Z", True)])
        self.assertEqual(server.lines[2:], ["GET /v2/sandboxes/s/jobs?limit=200&cursor=1"])

    def test_a_command_is_found_again_in_one_call_and_goes_on_from_the_saved_place(self):
        server = self.serve(sandbox("running"), job("running", stdout="ab", next="2"), job("running", stdout="c", next="3"),
                            job("finished", stdout="d", next="4"), job("finished", next="4"), job("finished", stdout="abcd", exit_code=4))
        box = server.client().sandboxes.get("s")
        found = box.jobs.get("j", after="2")
        self.assertEqual((found.id, found.state, found.sandbox.id, found.sandbox.state), ("j", "running", "s", "running"))
        self.assertEqual(server.lines[1:], ["GET /v2/sandboxes/s/jobs/j"])
        self.assertEqual([chunk.stdout for chunk in found.stream()], ["c", "d"])
        self.assertEqual(found.wait().exit_code, 4)
        self.assertEqual(server.lines[2:5], [f"GET /v2/sandboxes/s/jobs/j/logs?after={after}&wait_seconds=20" for after in "234"])
        self.assertEqual({r.method for r in server.seen}, {"GET"})

    def test_without_a_place_a_stream_begins_at_the_start_and_what_is_wrong_sends_nothing(self):
        server = self.serve(answer=lambda r: job("finished") if "/jobs/" in r.path else sandbox("running"))
        box = server.client().sandboxes.get("s")
        for start in ({}, {"after": None}, {"after": ""}):
            [*box.jobs.get("j", **start).stream()]
            self.assertNotIn("after", server.seen[-1].query)
        server.seen.clear()
        for wrong in (("",), ("../x",), (None,)):
            with self.assertRaises(ValueError, msg=wrong):
                box.jobs.get(*wrong)
        for after in (0, False, b"1"):
            with self.assertRaises(ValueError, msg=after):
                box.jobs.get("j", after=after)
        self.assertEqual(server.seen, [])

    def test_a_command_whose_output_is_gone_says_so(self):
        server = self.serve(sandbox("running"), refusal(404, "not_found"))
        with self.assertRaises(HeavenError) as raised:
            server.client().sandboxes.get("s").jobs.get("j")
        self.assertEqual((raised.exception.code, raised.exception.job), ("not_found", "j"))


OVER = {"reason": {"code": "execution_timeout", "message": "The command reached its time limit."}}


class ExecutionTimeoutTest(HeavenTest):
    def test_it_is_sent_only_when_it_is_set_and_changes_no_other_limit(self):
        for call in (lambda box, **o: box.exec("make", **o), lambda box, **o: box.exec_argv(["make"], **o),
                     lambda box, **o: asyncio.run(box.exec_async("make", **o))):
            server = self.serve(answer=lambda r: job("running") if r.method == "POST" else sandbox("running"))
            box = server.client().sandboxes.get("s")
            call(box, wait=False)
            call(box, wait=False, stdin_open=True, stdin_timeout_seconds=5, timeout=7, execution_timeout_seconds=60)
            plain, limited = (r.json for r in server.seen[1:])
            self.assertEqual({*plain}, {"command"})
            self.assertEqual({k: v for k, v in limited.items() if k != "command"},
                             {"stdin_open": True, "stdin_timeout_seconds": 5, "execution_timeout_seconds": 60})

    def test_a_command_that_reached_it_says_so_beside_its_own_exit_code_and_output(self):
        # A program can take the signal that ends it and exit with 0.
        for exit_code in (0, 143):
            over = job("cancelled", exit_code=exit_code, stdout="ok 1\n", stdout_bytes=5, next="5", **OVER)
            printed = []
            for call in (lambda box: box.exec("make", execution_timeout_seconds=1),
                         lambda box: box.exec("make", execution_timeout_seconds=1, on_stdout=printed.append),
                         lambda box: box.exec("make", wait=False).wait(), lambda box: box.jobs.get("j").wait(),
                         lambda box: box.result("j")):
                server = self.serve(answer=lambda r: over if "s/jobs" in r.path or r.path.endswith("/exec") else sandbox("running"))
                box = server.client().sandboxes.get("s")
                with self.subTest(exit_code=exit_code):
                    ended = call(box)
                    self.assertEqual((ended.state, ended.reason.code, ended.exit_code, ended.stdout),
                                     ("cancelled", "execution_timeout", exit_code, "ok 1\n"))
            self.assertEqual(printed, ["ok 1\n"])
        # Only one without an exit code is an error, as before.
        server = self.serve(sandbox("running"), job("cancelled", exit_code=None, **OVER))
        with self.assertRaises(SandboxFailed) as raised:
            server.client().sandboxes.get("s").exec("make", execution_timeout_seconds=1)
        self.assertEqual((raised.exception.code, raised.exception.state, raised.exception.handle.reason.code),
                         ("job_failed", "cancelled", "execution_timeout"))
        self.assertIn("reached its time limit", raised.exception.message)


if __name__ == "__main__":
    unittest.main()

"""Finding a sandbox or a command again, and running a program by its
arguments."""
import json
import pickle
import shutil
import subprocess
import unittest

from fake_heaven import DROP, HeavenTest, job, refusal, sandbox

from heaven import HeavenError, SandboxTimeout


class GetOrCreateTest(HeavenTest):
    def test_one_that_exists_stays_as_it_is(self):
        for state in ("running", "paused", "stopped", "queued", "failed"):
            server = self.serve(sandbox(state, labels={"team": "web"}))
            box, created = server.client().sandboxes.get_or_create("web", size="large", labels={"team": "other"})
            self.assertEqual((box.state, box.labels, created), (state, {"team": "web"}, False))
            self.assertEqual(server.lines, ["GET /v2/sandboxes/web"])

    def test_one_that_is_missing_is_created_with_the_options_and_waited_for(self):
        server = self.serve(refusal(404, "not_found"), sandbox("queued"), sandbox("running"))
        box, created = server.client().sandboxes.get_or_create("web", size="small", idempotency_key="k")
        self.assertEqual((box.state, created), ("running", True))
        self.assertEqual([r.method for r in server.seen], ["GET", "POST", "GET"])
        self.assertEqual((server.seen[1].json, server.seen[1].key), ({"name": "web", "size": "small"}, "k"))

    def test_one_that_somebody_else_makes_meanwhile_is_looked_up_once_more(self):
        server = self.serve(refusal(404, "not_found"), refusal(409, "name_taken"), sandbox("starting"))
        box, created = server.client().sandboxes.get_or_create("web")
        self.assertEqual((box.state, created), ("starting", False))
        self.assertEqual([r.method for r in server.seen], ["GET", "POST", "GET"])
        # It went away again. Nothing goes round in circles.
        server = self.serve(refusal(404, "not_found"), refusal(409, "name_taken"), refusal(404, "not_found"))
        with self.assertRaises(HeavenError) as raised:
            server.client().sandboxes.get_or_create("web")
        self.assertEqual((raised.exception.code, len(server.seen)), ("name_taken", 3))

    def test_the_id_of_a_sandbox_is_not_taken_for_its_name(self):
        # Heaven finds a sandbox by its ID too, even one that was deleted.
        other = sandbox("deleted", sandbox="sb_1", name="web")
        for script in ([other], [refusal(404, "not_found"), refusal(409, "name_taken"), other]):
            server = self.serve(*script)
            with self.assertRaisesRegex(HeavenError, "'sb_1' is the ID of sandbox 'web' and not a name") as raised:
                server.client().sandboxes.get_or_create("sb_1")
            self.assertEqual((raised.exception.code, raised.exception.field), ("invalid_request", "name"))
            self.assertEqual(len(server.seen), len(script))
        # Any name that Heaven allows is only compared.
        for name in ("a", "sb-1", "a" + "-9" * 31):
            box, created = self.serve(sandbox("running", name=name)).client().sandboxes.get_or_create(name)
            self.assertEqual((box.name, created), (name, False))

    def test_any_other_error_creates_nothing(self):
        server = self.serve(refusal(403, "permission_missing"))
        with self.assertRaises(HeavenError):
            server.client().sandboxes.get_or_create("web")
        self.assertEqual(len(server.seen), 1)
        with self.assertRaises(TypeError):
            server.client().sandboxes.get_or_create("web", sise="small")
        self.assertEqual(len(server.seen), 1)

    def test_one_that_it_made_is_never_deleted_because_others_can_have_it_by_now(self):
        why = {"code": "queue_expired", "message": "There was no room."}
        for read, code, text in ((sandbox("queued"), None, "in time. Sandbox s was created .* was not deleted. It can still run"),
                                 (sandbox("pausing"), None, "in time. Sandbox s was created .* was not deleted. It can still run"),
                                 (refusal(403, "permission_missing"), "permission_missing", "Sandbox s was created"),
                                 (sandbox("failed", reason=why), "sandbox_failed", "There was no room")):
            made = []

            def answer(r):
                if r.method == "POST":
                    made.append(r.json)
                    return sandbox("queued")
                return read if made else refusal(404, "not_found")

            server = self.serve(answer=answer)
            api = server.client().sandboxes
            with self.assertRaisesRegex((HeavenError, SandboxTimeout), text) as raised:
                api.get_or_create("web", timeout=2, idempotency_key="mine")
            error = raised.exception
            self.assertEqual(getattr(error, "code", None), code)
            self.assertEqual(error.handle.id if code is None else error.sandbox, "s")
            self.assertEqual([r.method for r in server.seen if r.method != "GET"], ["POST"])
            if code is None:
                # Another client finds the same one and only that one is there.
                read = sandbox("queued")
                found, created = server.client().sandboxes.get_or_create("web")
                self.assertEqual((found.id, found.state, created, len(made)), ("s", "queued", False, 1))
        # Without a wait it is there at once.
        server = self.serve(refusal(404, "not_found"), sandbox("queued"))
        box, created = server.client().sandboxes.get_or_create("web", wait=False)
        self.assertEqual((box.state, created, len(server.seen)), ("queued", True, 2))

    def test_a_strict_create_still_refuses_a_name_that_is_taken(self):
        server = self.serve(refusal(409, "name_taken"))
        with self.assertRaises(HeavenError) as raised:
            server.client().sandboxes.create("web")
        self.assertEqual((raised.exception.code, server.lines), ("name_taken", ["POST /v2/sandboxes"]))


class ReferenceTest(HeavenTest):
    def test_a_command_is_found_again_from_json_and_its_output_goes_on_where_the_reader_was(self):
        server = self.serve(sandbox("running"), job("running"), job("running"),
                            job("running", stdout="b", next="2"), job("finished", stdout="c", next="3"), job("finished", next="3"),
                            job("finished", exit_code=4))
        client = server.client()
        started = client.sandboxes.get("s").exec("make", wait=False)
        self.assertEqual(started.reference(), {"sandbox": "s", "job": "j"})
        text = json.dumps(started.reference(after="1"))
        self.assertEqual(json.loads(text), {"sandbox": "s", "job": "j", "after": "1"})
        found = client.sandboxes.reattach(json.loads(text))
        self.assertEqual([chunk.stdout for chunk in found.stream()], ["b", "c"])
        self.assertEqual(found.wait().exit_code, 4)
        self.assertEqual([r.method for r in server.seen].count("POST"), 1)
        self.assertEqual(server.lines[2:6], ["GET /v2/sandboxes/s/jobs/j"] + [
            f"GET /v2/sandboxes/s/jobs/j/logs?after={after}&wait_seconds=20" for after in "123"])

    def test_a_command_is_followed_with_a_key_that_may_not_read_sandboxes(self):
        def answer(r):
            if "/jobs/" not in r.path:
                return refusal(403, "permission_missing", permission="status")
            if r.path.endswith("/input"):
                return 200, {"sandbox": "sb_1", "job": "j", "offset": 0, "closed": r.json["end"]}
            ended = r.path.endswith("/cancel") or "wait_seconds" in r.query
            return job("cancelled" if ended else "running", sandbox="sb_1", exit_code=143 if ended else None,
                       **({"stdout": "b", "next": "2", "stdout_bytes": 2} if r.path.endswith("/logs") and r.query.get("after") == "1" else
                          {"next": "2", "stdout_bytes": 2}))

        server = self.serve(answer=answer)
        api = server.client().sandboxes
        # A name, as a person would write it. It could move to another
        # sandbox, so everything after the first answer uses the ID.
        found = api.reattach({"sandbox": "web", "job": "j", "after": "1"})
        self.assertEqual((found.sandbox_id, found.state, server.lines), ("sb_1", "running", ["GET /v2/sandboxes/web/jobs/j"]))
        self.assertEqual(found.reference(after="1"), {"sandbox": "sb_1", "job": "j", "after": "1"})
        # It has no sandbox, and does not go and get one.
        self.assertFalse(hasattr(found, "sandbox"))
        with self.assertRaisesRegex(AttributeError, r"get\(job.sandbox_id\), which needs the status permission"):
            found.sandbox
        self.assertEqual(len(server.seen), 1)
        self.assertEqual("".join(chunk.stdout for chunk in found.stream()), "b")
        self.assertEqual(found.wait().exit_code, 143)
        self.assertEqual(found.stdin_offset(), 0)
        found.close_stdin()
        ended = pickle.loads(pickle.dumps(found.cancel())) if type(found).__name__ == "SandboxJob" else found.cancel()
        self.assertEqual((ended.state, ended.sandbox_id, hasattr(ended, "sandbox")), ("cancelled", "sb_1", False))
        self.assertTrue(all(r.path.startswith("/v2/sandboxes/sb_1/jobs/j") for r in server.seen[1:]), server.lines)
        # Who needs the sandbox asks for it, and hears what the key lacks.
        with self.assertRaises(HeavenError) as raised:
            api.get(found.sandbox_id)
        self.assertEqual(raised.exception.permission, "status")

    def test_a_command_of_a_sandbox_that_you_have_keeps_it(self):
        server = self.serve(sandbox("running"), *[job("finished")] * 3)
        box = server.client().sandboxes.get("s")
        for found in (box.exec("make"), box.result("j"), box.logs("j")):
            self.assertEqual((found.sandbox.id, found.sandbox.state, found.sandbox_id), ("s", "running", "s"))
        self.assertEqual(len(server.seen), 4)

    def test_a_reference_from_later_works_and_one_that_is_wrong_sends_nothing(self):
        server = self.serve(answer=lambda r: job("finished"))
        api = server.client().sandboxes
        for start in ({}, {"after": None}, {"after": ""}, {"more": 1}):
            found = api.reattach({"sandbox": "s", "job": "j", **start})
            self.assertEqual(found.reference(after=""), {"sandbox": "s", "job": "j"})
            [*found.stream()]
            self.assertNotIn("after", server.seen[-1].query)
        server.seen.clear()
        for wrong in ('{"sandbox":"s","job":"j"}', {}, {"sandbox": "s"}, {"sandbox": "../x", "job": "j"}, {"sandbox": "s", "job": "a/b"},
                      *({"sandbox": "s", "job": "j", "after": after} for after in (0, False, 7, 0.0, [], {}, b""))):
            with self.assertRaises(ValueError, msg=wrong):
                api.reattach(wrong)
        self.assertEqual(server.seen, [])

    def test_a_command_whose_answer_was_lost_names_its_job(self):
        server = self.serve(answer=lambda r: DROP if r.method == "POST" else sandbox("running"))
        with self.assertRaises(HeavenError) as raised:
            server.client(max_retries=0).sandboxes.get("s").exec("make")
        self.assertEqual(raised.exception.job, server.seen[1].key)


class PagesTest(HeavenTest):
    def test_iterate_reads_the_next_page_only_when_it_is_needed(self):
        page = [(200, {"sandboxes": [sandbox("running", sandbox=name)[1]], "next_cursor": more}) for name, more in (("a", "2"), ("b", None))]
        server = self.serve(*page, *page)
        api = server.client().sandboxes
        self.assertEqual(next(iter(api.iterate(state="running"))).id, "a")
        self.assertEqual(server.lines, ["GET /v2/sandboxes?state=running&limit=200"])
        server.script[:] = page
        self.assertEqual([box.id for box in api.iterate()], ["a", "b"])

    def test_every_list_goes_on_after_an_empty_page_and_ends_without_a_cursor_or_when_it_goes_in_circles(self):
        file, summary = {"path": "/work/a", "kind": "file", "size": 1}, {"job": "j", "submitted_at": "2026-12-23T10:00:00Z", "expired": False}
        for items, entry, read in (("sandboxes", sandbox("running")[1], lambda api, box: api.iterate()),
                                   ("entries", file, lambda api, box: box.fs.iterate("/work")),
                                   ("jobs", summary, lambda api, box: box.jobs.list())):
            for last in ({"next_cursor": None}, {}):
                with self.subTest(items, last=last):
                    server = self.serve(sandbox("running"), (200, {items: [], "next_cursor": "1"}), (200, {items: [entry], "next_cursor": "2"}),
                                        (200, {items: [], "next_cursor": "3"}), (200, {items: [entry], **last}))
                    api = server.client().sandboxes
                    self.assertEqual(len([*read(api, api.get("s"))]), 2)
                    self.assertEqual([(r.json or r.query).get("cursor") for r in server.seen[1:]], [None, "1", "2", "3"])
            for circle in (["1", "1"], ["1", "2", "3", "1"]):
                with self.subTest(items, circle=circle):
                    server = self.serve(sandbox("running"), *[(200, {items: [entry], "next_cursor": cursor}) for cursor in circle])
                    api, got = server.client().sandboxes, []
                    with self.assertRaises(HeavenError) as raised:
                        for item in read(api, api.get("s")):
                            got.append(item)
                    # The pages before are whole, and none is read twice.
                    self.assertEqual((raised.exception.code, len(got), len(server.seen)), ("no_answer", len(circle) - 1, 1 + len(circle)))


HARD = ["", " ", "a b", "$HOME", "`id`", "$(id)", "a;b", "a&&b", "|", ">", "*", "~", "'", "''", '"', "it's", "\\", "a\\'b", "!x", "#c",
        "-n", "--", "line\nbreak", "\ttab", "é", "{a,b}", "A=b", "%s"]


class ArgumentsTest(HeavenTest):
    def line(self, argv, **options):
        server = self.serve(sandbox("running"), job("finished"))
        server.client().sandboxes.get("s").exec_argv(argv, **options)
        return server.seen[1].json

    @unittest.skipUnless(shutil.which("bash"), "needs bash")
    def test_every_argument_arrives_as_it_is_and_none_means_anything_to_bash(self):
        def run(argv):
            line = self.line(argv)["command"]
            return subprocess.run(["bash", "-c", line], capture_output=True, env={"PATH": "/usr/bin:/bin"})

        self.assertEqual(run(["printf", "%s\\0", *HARD]).stdout, "".join(arg + "\0" for arg in HARD).encode())
        self.assertEqual(run(["true"]).returncode, 0)
        # A word that bash would read as its own is only a program that is missing.
        for word in ("if", "!", "A=b", "{", "[[", "a b", ""):
            self.assertEqual(run([word, "true"]).returncode, 127, word)

    def test_it_takes_the_options_of_exec_and_refuses_what_is_no_list_of_arguments(self):
        self.assertEqual(self.line(["cat"], cwd="/tmp", env={"A": "b"}, stdin="x"),
                         {"command": "'cat'", "cwd": "/tmp", "env": {"A": "b"}, "stdin": "x", "wait_seconds": 1})
        server = self.serve(sandbox("running"))
        box = server.client().sandboxes.get("s")
        for wrong in ([], "ls -l", b"ls", ["ls", 1], ["ls", None], ["ls", "a\0b"], ["\0"]):
            with self.assertRaises(ValueError, msg=wrong):
                box.exec_argv(wrong)
        self.assertEqual(len(server.seen), 1)


if __name__ == "__main__":
    unittest.main()

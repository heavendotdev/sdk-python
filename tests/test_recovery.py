"""A change that Heaven accepted outlasts status reads that fail for a while.
The same cases run in every SDK: eight seconds of errors, then the original
sandbox, with no second create and no delete."""
import unittest

from fake_heaven import DROP, HeavenTest, refusal, sandbox

from heaven import HeavenError, SandboxFailed, SandboxTimeout

OUTAGES = {
    "Heaven restarting": refusal(503, "unavailable", retry_after_seconds=2),
    "a proxy's 502": (502, b"<html>Bad gateway</html>"),
    "Cloudflare without Heaven": (530, b"<html>error code: 1033</html>"),
    "Cloudflare timing out": (524, b"<html>A timeout occurred</html>"),
    "a proxy's 500": (500, b"<html>Internal Server Error</html>"),
    "a lost connection": DROP,
}

# What each change sends, and the sandbox it starts from.
CHANGES = {
    "create": ("POST /v2/sandboxes", None, lambda api, box, **o: api.create("web", **o)),
    "start": ("POST /v2/sandboxes/s/start", "stopped", lambda api, box, **o: box.start(**o)),
    "resume": ("POST /v2/sandboxes/s/resume", "paused", lambda api, box, **o: box.resume(**o)),
    "fork": ("POST /v2/sandboxes/s/fork", "stopped", lambda api, box, **o: box.fork("copy", **o)),
}


class RecoveryTest(HeavenTest):
    def outage(self, before, seconds=8.0, reply=OUTAGES["Heaven restarting"], everything=False):
        """A server that accepts each change, then fails status reads, or
        every request, for ``seconds`` after the change."""
        made = {}
        began = []
        target = ["s"]

        def answer(r):
            down = began and self.clock.now < began[0] + seconds
            if down and (everything or r.path.startswith("/v2/runs/")):
                return reply
            if r.method == "DELETE":
                return sandbox("deleted", sandbox=target[0])
            if r.method == "POST":
                # A fork makes a sandbox of its own.
                began[:], target[:] = [self.clock.now], ["c" if r.path.endswith("/fork") else "s"]
                made.setdefault(r.key, len(made))
                return sandbox("queued", sandbox=target[0], run=f"r{made[r.key]}")
            if r.path.startswith("/v2/runs/"):
                return sandbox("running", sandbox=target[0], run=r.path.split("/")[-1])
            return sandbox(before or "running")

        self.made, self.began = made, began
        return self.serve(answer=answer)

    def start(self, change, **options):
        line, before, call = CHANGES[change]
        server = self.outage(before, **options.pop("outage", {}))
        api = server.client().sandboxes
        box = api.get("s") if before else None
        return server, line, lambda **o: call(api, box, **{**options, **o})

    def assertRecovered(self, server, line, result):
        self.assertEqual(result.state, "running")
        self.assertEqual(result.run, "r0")
        self.assertEqual([r.line for r in server.seen if r.method != "GET"], [line])
        self.assertEqual(len(self.made), 1)
        self.assertGreaterEqual(server.seen[-1].at - self.began[0], 8)

    def test_eight_seconds_of_failed_status_reads_end_in_the_original_sandbox(self):
        for change in CHANGES:
            for name, reply in OUTAGES.items():
                with self.subTest(change=change, outage=name):
                    server, line, call = self.start(change, outage={"reply": reply})
                    self.assertRecovered(server, line, call())

    def test_a_detached_change_is_followed_through_the_outage_by_its_handle(self):
        for change in CHANGES:
            with self.subTest(change):
                server, line, call = self.start(change)
                accepted = call(wait=False)
                self.assertEqual(accepted.state, "queued")
                self.assertRecovered(server, line, accepted.wait())

    def test_a_wait_that_ends_during_the_outage_says_so_and_goes_on_from_its_handle(self):
        for change in CHANGES:
            with self.subTest(change):
                server, line, call = self.start(change)
                with self.assertRaises(SandboxTimeout) as raised:
                    call(timeout=3)
                if change in ("create", "fork"):
                    # Nobody got the new sandbox, so it must not start later.
                    self.assertIn("so it was deleted", str(raised.exception))
                    self.assertEqual(server.lines[-1].split("?")[0], "DELETE /v2/sandboxes/" + ("c" if change == "fork" else "s"))
                else:
                    self.assertNotIn("DELETE", " ".join(server.lines))
                    self.assertRecovered(server, line, raised.exception.handle.wait())

    def test_a_new_sandbox_that_cannot_be_deleted_is_named_in_the_error(self):
        server, line, call = self.start("create", outage={"seconds": 1000, "everything": True})
        with self.assertRaises(HeavenError) as raised:
            call(timeout=3)
        self.assertEqual((raised.exception.code, raised.exception.run), ("cleanup_failed", "r0"))
        self.assertIn("Sandbox s did not start, and deleting it failed", raised.exception.message)
        self.assertEqual(len(self.made), 1)

    def test_a_change_whose_answer_was_lost_is_sent_again_with_its_key_and_made_once(self):
        for change in CHANGES:
            with self.subTest(change):
                server, line, call = self.start(change, outage={"reply": DROP, "seconds": 30, "everything": True})
                self.began[:] = [self.clock.now]  # Heaven is away from the start.
                with self.assertRaises(HeavenError) as raised:
                    call()
                self.assertEqual(raised.exception.code, "no_answer")
                key = raised.exception.idempotency_key
                self.assertIn(f"Send it again with idempotency key {key}", raised.exception.message)
                self.clock.now += 30
                result = call(idempotency_key=key)
                self.assertEqual((result.state, result.run), ("running", "r0"))
                self.assertEqual({r.key for r in server.seen if r.method == "POST"}, {key})
                self.assertEqual((len(self.made), [r for r in server.seen if r.method == "DELETE"]), (1, []))

    def test_a_refusal_during_the_wait_is_not_an_outage(self):
        # Heaven answered, and the same read would be refused again.
        server, line, call = self.start("start", outage={"reply": refusal(403, "permission_missing")})
        with self.assertRaises(HeavenError) as raised:
            call()
        self.assertEqual((raised.exception.code, raised.exception.run), ("permission_missing", "r0"))
        self.assertEqual(self.clock.now, 1000)


class QueueDeadlineTest(HeavenTest):
    def test_a_start_that_waited_too_long_says_so_and_deletes_nothing(self):
        expired = {"code": "queue_expired", "message": "There was no room for it in time."}
        for change, (line, before, call) in CHANGES.items():
            with self.subTest(change):
                after = "failed" if before is None or change == "fork" else before
                server = self.serve(sandbox(before or "running"), sandbox("queued"), sandbox("queued"),
                                    sandbox(after, reason=expired))
                api = server.client().sandboxes
                box = api.get("s")
                with self.assertRaises(SandboxFailed) as raised:
                    call(api, box, queue_timeout_seconds=60)
                self.assertEqual((raised.exception.state, raised.exception.handle.reason.code), (after, "queue_expired"))
                self.assertEqual(server.seen[1].json["queue_timeout_seconds"], 60)
                self.assertNotIn("DELETE", " ".join(server.lines))


if __name__ == "__main__":
    unittest.main()

"""What the SDK sends again, and what it does not."""
import unittest
from unittest import mock

from fake_heaven import DROP, HeavenTest, refusal, sandbox

import heaven.client
from heaven import HeavenError

PASSING = {
    "a busy sandbox": (refusal(409, "sandbox_busy", retry_after_seconds=1), 1),
    "a restart": (refusal(503, "unavailable", retry_after_seconds=2), 2),
    "too many starts": (refusal(429, "too_many_starts", retry_after_seconds=60, limit=60), 60),
    "a proxy without Heaven": ((502, b"<html>Bad gateway</html>"), 0),
    "a lost connection": (DROP, 0),
    "an answer that was cut short": ((200, b'{"sandbox":"s"'), 0),
}


class RetryTest(HeavenTest):
    def test_passing_trouble_is_sent_again_three_times_with_the_same_key(self):
        for name, (reply, asked) in PASSING.items():
            with self.subTest(name):
                failures = 3
                server = self.serve(answer=lambda r: reply if len(server.seen) <= failures else sandbox("running"))
                self.assertEqual(server.client().sandboxes.create("web").state, "running")
                self.assertEqual(len(server.seen), 4)
                self.assertEqual(len({r.key for r in server.seen}), 1)
                self.assertEqual([r.json for r in server.seen], [{"name": "web"}] * 4)
                for i, step in enumerate((0.5, 1, 2)):
                    waited = server.seen[i + 1].at - server.seen[i].at - asked
                    self.assertTrue(step / 2 - 0.001 <= waited <= step * 1.5 + 0.001, waited)

                failures = 100
                server.seen.clear()
                with self.assertRaises(HeavenError) as raised:
                    server.client().sandboxes.create(idempotency_key="mine")
                self.assertEqual(raised.exception.idempotency_key, "mine")
                self.assertEqual(len(server.seen), 4)

    def test_a_request_that_times_out_is_sent_again(self):
        for error in (TimeoutError("timed out"), heaven.client.urllib.error.URLError(TimeoutError("timed out"))):
            opener = mock.Mock(open=mock.Mock(side_effect=error))
            with mock.patch.object(heaven.client, "_OPENER", opener), self.assertRaises(HeavenError) as raised:
                heaven.Heaven("k").sandboxes.list()
            self.assertEqual(raised.exception.code, "no_answer")
            self.assertEqual(str(raised.exception), "Heaven did not answer in time. Try again in a moment.")
            self.assertEqual(opener.open.call_count, 4)

    def test_a_refusal_is_raised_at_once_with_its_details(self):
        for reply, expected in (
            (refusal(402, "insufficient_credit", missing_micros=10_000), dict(code="insufficient_credit", status=402, missing_micros=10_000)),
            (refusal(403, "permission_missing", permission="create"), dict(code="permission_missing", permission="create")),
            (refusal(409, "wrong_state", state="paused", run="r"), dict(code="wrong_state", state="paused", run="r")),
            (refusal(503, "unavailable", retry_after_seconds=61), dict(code="unavailable", retry_after_seconds=61)),
            ((403, b"<html>Blocked</html>"), dict(code="no_answer", status=403)),
        ):
            server = self.serve(reply)
            with self.assertRaises(HeavenError) as raised:
                server.client().sandboxes.create()
            self.assertEqual({k: getattr(raised.exception, k) for k in expected}, expected)
            self.assertEqual(len(server.seen), 1)

    def test_max_retries_0_sends_once(self):
        server = self.serve(DROP)
        with self.assertRaisesRegex(HeavenError, "^The connection to Heaven failed. Try again in a moment.$"):
            server.client(max_retries=0).sandboxes.list()
        self.assertEqual(len(server.seen), 1)

    def test_the_key_goes_only_to_heavens_own_address(self):
        server = self.serve((200, {}), gzip_answers=True)
        client = server.client()
        for path in ("//evil.example/x", "/\\evil.example", "https://evil.example/x", "/v2/../x", "/v2/a%2fb", "/v2/x?y=1"):
            with self.assertRaises(ValueError, msg=path):
                client.request("GET", path)
        self.assertEqual(client.request("POST", "/v2/sandboxes", body={}), {})
        self.assertEqual(len(server.seen), 1)
        self.assertEqual(server.seen[0].headers["authorization"], "Bearer project-key")
        self.assertTrue(server.seen[0].key)


if __name__ == "__main__":
    unittest.main()

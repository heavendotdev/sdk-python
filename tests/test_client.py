"""What the SDK sends again, and what it does not."""
import inspect
import os
import pathlib
import platform
import subprocess
import sys
import unittest
from unittest import mock

from fake_heaven import DROP, HeavenTest, refusal, sandbox

import heaven.client
from heaven import Heaven, HeavenError

PASSING = {
    "a busy sandbox": (refusal(409, "sandbox_busy", retry_after_seconds=1), 1),
    "a restart": (refusal(503, "unavailable", retry_after_seconds=2), 2),
    "too many starts": (refusal(429, "too_many_starts", retry_after_seconds=60, limit=60), 60),
    "a proxy without Heaven": ((502, b"<html>Bad gateway</html>"), 0),
    "a lost connection": (DROP, 0),
    "an answer that was cut short": ((200, b'{"sandbox":"s"'), 0),
}


class RetryTest(HeavenTest):
    def test_passing_trouble_is_sent_again_five_times_with_the_same_key(self):
        for name, (reply, asked) in PASSING.items():
            with self.subTest(name):
                failures = 5
                server = self.serve(answer=lambda r: reply if len(server.seen) <= failures else sandbox("running"))
                self.assertEqual(server.client().sandboxes.create("web").state, "running")
                self.assertEqual(len(server.seen), 6)
                self.assertEqual(len({r.key for r in server.seen}), 1)
                self.assertEqual([r.json for r in server.seen], [{"name": "web"}] * 6)
                for i, step in enumerate((0.5, 1, 2, 4, 5)):
                    waited = server.seen[i + 1].at - server.seen[i].at - asked
                    self.assertTrue(step / 2 - 0.001 <= waited <= step * 1.5 + 0.001, waited)

                failures = 100
                server.seen.clear()
                with self.assertRaises(HeavenError) as raised:
                    server.client().sandboxes.create(idempotency_key="mine")
                self.assertEqual(raised.exception.idempotency_key, "mine")
                self.assertEqual(len(server.seen), 6)

    def test_a_request_that_times_out_is_sent_again(self):
        for error in (TimeoutError("timed out"), heaven.client.socket.timeout("timed out")):
            with mock.patch.object(heaven.client._Connections, "send", side_effect=error) as send:
                with self.assertRaises(HeavenError) as raised:
                    heaven.Heaven("k").sandboxes.list()
            self.assertEqual(raised.exception.code, "no_answer")
            self.assertEqual(str(raised.exception), "Heaven did not answer in time. Try again in a moment.")
            self.assertEqual(send.call_count, 6)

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

    def test_an_error_says_whether_to_try_again_whether_it_happened_and_all_that_heaven_said(self):
        # A code and a field from a later Heaven arrive as they are.
        for reply, expected in (
            (refusal(409, "new_code", new_field=[1]), (False, False, "new_code", [1])),
            (refusal(429, "too_many_starts", retry_after_seconds=61), (True, False, "too_many_starts", None)),
            (DROP, (True, True, "no_answer", None)),
        ):
            server = self.serve(reply)
            with self.assertRaises(HeavenError) as raised:
                server.client(max_retries=0).sandboxes.create(idempotency_key="mine")
            error = raised.exception
            self.assertEqual((error.retryable, error.outcome_unknown, error.code, error.details.get("new_field")), expected)
            self.assertEqual(error.idempotency_key, "mine")
        # A read changed nothing.
        with self.assertRaises(HeavenError) as raised:
            self.serve(DROP).client(max_retries=0).sandboxes.list()
        self.assertEqual((raised.exception.retryable, raised.exception.outcome_unknown), (True, False))
        self.assertIsNotNone(raised.exception.__cause__)

    def test_a_change_that_may_have_been_made_says_so_whatever_came_last(self):
        restarting = refusal(503, "unavailable", retry_after_seconds=1)
        calls = {"create": lambda api, box: api.create(), "exec": lambda api, box: box.exec("make"),
                 "mkdir": lambda api, box: box.fs.mkdir("a")}
        for name, call in calls.items():
            for first, last, unknown in ((DROP, refusal(429, "too_many_starts", retry_after_seconds=61), True),
                                         (DROP, refusal(409, "wrong_state", state="stopped"), True),
                                         (restarting, refusal(409, "wrong_state", state="stopped"), True),
                                         (restarting, restarting, True),
                                         (refusal(429, "too_many_requests", retry_after_seconds=1), refusal(409, "wrong_state"), False)):
                with self.subTest(name, first=first, last=last):
                    posts = []

                    def answer(r):
                        if r.method == "GET":
                            return sandbox("running")
                        posts.append(r)
                        # Two, because a lost connection that was kept is replaced at once.
                        return first if len(posts) <= 2 else last

                    api = self.serve(answer=answer).client().sandboxes
                    with self.assertRaises(HeavenError) as raised:
                        call(api, api.get("s"))
                    error = raised.exception
                    self.assertEqual((error.code, error.outcome_unknown), (last[1]["error"]["code"], unknown))
                    self.assertEqual({r.key for r in posts}, {error.idempotency_key})
                    # The key is also the ID of the command to look for.
                    self.assertEqual(error.job, error.idempotency_key if name == "exec" and unknown else None)
                    if unknown and last is not restarting:
                        self.assertIn(f"may have been made. Send it again with idempotency key {error.idempotency_key}", str(error))
        # A read changed nothing.
        with self.assertRaises(HeavenError) as raised:
            self.serve(answer=lambda r: restarting).client().sandboxes.get("s")
        self.assertFalse(raised.exception.outcome_unknown)

    def test_heaven_can_say_itself_that_a_refused_change_may_have_been_made(self):
        # A program sends a change again that it sent before, and Heaven
        # refuses it at once. Heaven knows that the first one was passed on.
        calls = {"create": lambda api, box: api.create(idempotency_key="mine"),
                 "exec": lambda api, box: box.exec("make", idempotency_key="mine"),
                 "upload": lambda api, box: box.write_file("a", b"1", idempotency_key="mine"),
                 "mkdir": lambda api, box: box.fs.mkdir("a", idempotency_key="mine"),
                 "edit": lambda api, box: box.fs.edit("a", "1", "2", idempotency_key="mine")}
        said = [({"outcome_unknown": True}, True), ({}, False)] + [({"outcome_unknown": no}, False) for no in (False, None, 1, "true", [True])]
        for name, call in calls.items():
            for status, code in ((409, "wrong_state"), (403, "permission_missing"), (404, "not_found")):
                for more, unknown in said:
                    with self.subTest(name, code=code, more=more):
                        reply = refusal(status, code, state="stopped", **more)
                        server = self.serve(answer=lambda r: sandbox("running") if r.method == "GET" else reply)
                        api = server.client().sandboxes
                        with self.assertRaises(HeavenError) as raised:
                            call(api, api.get("s"))
                        error = raised.exception
                        self.assertEqual((error.outcome_unknown, error.code, error.status, error.state, error.idempotency_key),
                                         (unknown, code, status, "stopped", "mine"))
                        self.assertEqual(error.job, "mine" if name == "exec" and unknown else None)
                        self.assertEqual(error.details, reply[1]["error"])
                        self.assertEqual([r.key for r in server.seen if r.method == "POST"], ["mine"])
                        self.assertEqual("may have been made. Send it again with idempotency key mine" in str(error), unknown)
        # What it said once stays true when a later try is refused without it.
        server = self.serve(sandbox("running"), refusal(409, "sandbox_busy", retry_after_seconds=1, outcome_unknown=True),
                            refusal(409, "wrong_state"))
        with self.assertRaises(HeavenError) as raised:
            server.client().sandboxes.get("s").exec("make")
        self.assertEqual((raised.exception.code, raised.exception.outcome_unknown), ("wrong_state", True))
        self.assertEqual({raised.exception.job}, {r.key for r in server.seen[1:]})
        # A read changed nothing, whatever Heaven says.
        server = self.serve(answer=lambda r: refusal(409, "wrong_state", outcome_unknown=True) if len(server.seen) > 1 else sandbox("running"))
        box = server.client().sandboxes.get("s")
        for read in (lambda: box.result("j"), lambda: box.read_file("a"), lambda: box.fs.stat("a"), box.storage):
            with self.assertRaises(HeavenError) as raised:
                read()
            self.assertEqual((raised.exception.outcome_unknown, raised.exception.idempotency_key), (False, None))

    def test_text_goes_out_in_its_own_bytes_and_half_a_character_not_at_all(self):
        server = self.serve(answer=lambda r: sandbox("running") if r.method == "GET" else (200, {"sandbox": "s", "sha256": "1" * 64}))
        box = server.client().sandboxes.get("s")
        text = "\u0436" * 360_000  # 2 bytes each, and 6 as an escape
        box.fs.edit("a", "x", text)
        sent = server.seen[-1]
        self.assertEqual((sent.json["new_text"] == text, sent.headers["content-type"]), (True, "application/json"))
        self.assertLess(len(sent.body), 721_000)
        # Heaven would put another character in its place, and take the wrong file.
        for call in (lambda: box.fs.remove("caf\udce9"), lambda: box.exec("cat", stdin="\ud83d"), lambda: box.write_file("caf\udce9", b"")):
            with self.assertRaises(ValueError):
                call()
        self.assertEqual(len(server.seen), 2)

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

    def test_a_request_says_which_system_and_agent_sent_it(self):
        python = "python/%d.%d.%d" % sys.version_info[:3]
        for env, agent, dnt in (
            ({"CLAUDECODE": "1", "CURSOR_AGENT": "private"}, f"{sys.platform}; {platform.machine()}; {python}; claude-code", None),
            ({"CURSOR_AGENT": "", "DO_NOT_TRACK": "0"}, f"{sys.platform}; {platform.machine()}; {python}", None),
            ({"CLAUDECODE": "1", "DO_NOT_TRACK": "1"}, None, "1"),
        ):
            with self.subTest(env), mock.patch.dict(os.environ, env, clear=True):
                server = self.serve((200, {}))
                server.client().request("GET", "/v2/sandboxes")
                sdk = f"heaven-python/{heaven.__version__}"
                self.assertEqual(server.seen[0].headers["user-agent"], f"{sdk} ({agent})" if agent else sdk)
                self.assertEqual(server.seen[0].headers.get("dnt"), dnt)

    def test_a_key_read_from_a_file_works_and_a_broken_one_is_not_repeated(self):
        server = self.serve((200, {}))
        Heaven("project-key\n", base_url=server.client().base_url).request("GET", "/v2/sandboxes")
        self.assertEqual(server.seen[0].headers["authorization"], "Bearer project-key")
        with self.assertRaises(ValueError) as caught:
            Heaven("hvn\nsecret", base_url=server.client().base_url)
        self.assertNotIn("secret", str(caught.exception))


class DefaultInstallTest(unittest.TestCase):
    def test_the_package_needs_nothing_else_until_the_asynchronous_client_is_made(self):
        # A finder that knows no httpx, whatever is installed here.
        program = """
import sys

class Missing:
    def find_spec(self, name, path=None, target=None):
        if name.split(".")[0] == "httpx":
            raise ModuleNotFoundError("No module named 'httpx'", name="httpx")

sys.meta_path.insert(0, Missing())
import heaven

heaven.Heaven("k").close()
try:
    heaven.AsyncHeaven("k")
except ImportError as error:
    print(error)
"""
        path = str(pathlib.Path(heaven.__file__).parents[1])
        out = subprocess.run([sys.executable, "-c", program], capture_output=True, text=True, env={**os.environ, "PYTHONPATH": path})
        self.assertEqual((out.stdout, out.stderr), ('AsyncHeaven needs httpx. Install it with: pip install "heaven-sdk[async]"\n', ""))


class ExportTest(unittest.TestCase):
    def test_every_public_class_is_exported(self):
        # Type checkers count a name that is not in __all__ as private.
        modules = (heaven._core, heaven.async_client, heaven.async_sandboxes, heaven.client, heaven.errors, heaven.files,
                   heaven.jobs, heaven.sandboxes)
        public = {name for module in modules for name, value in vars(module).items()
                  if inspect.isclass(value) and value.__module__ == module.__name__ and not name.startswith("_")}
        public -= {"ApiCore", "BoxCore", "Follow", "Input", "JobCore"}  # what the public ones are made of
        self.assertEqual(sorted(heaven.__all__), sorted(public | {"__version__"}))
        self.assertTrue(all(hasattr(heaven, name) for name in heaven.__all__))


if __name__ == "__main__":
    unittest.main()

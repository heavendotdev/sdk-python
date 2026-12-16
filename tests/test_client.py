"""The SDK against a loopback stand-in for the lobby (fake_heaven.py).

Answers come from tests/fixtures, copied from the lobby's own answers in
web/apps/docs/generated/responses.json; TestFixturesMatchTheLobby fails when
they drift from it or from the catalog's routes.
"""
from __future__ import annotations

import base64
import contextlib
import gzip
import importlib.util
import io
import json
import os
import pathlib
import socket
import sys
import tempfile
import unittest
import uuid
from unittest import mock
from typing import Any, Dict, List

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "src"))
sys.path.insert(0, str(HERE))

import heaven  # noqa: E402
from fake_heaven import DROP, FakeHeaven, Seen, ok, refusal  # noqa: E402
from heaven import (  # noqa: E402
    ConflictError,
    Heaven,
    HeavenError,
    NotFoundError,
    Operation,
    OperationGroup,
    OverCapacityError,
    PaymentRequiredError,
    RateLimitedError,
    UnavailableError,
    UnknownOutcomeError,
)

LOBBY = json.loads((HERE / "fixtures" / "lobby_responses.json").read_text())
CATALOG = json.loads((HERE / "fixtures" / "command_view.json").read_text())
REPO = HERE.parents[2]


def data(key: str) -> Any:
    return LOBBY[key]["data"]


class Case(unittest.TestCase):
    def client(self, fake: FakeHeaven, **kw: Any) -> Heaven:
        c = Heaven("heaven1-test-key", base_url=fake.url, **kw)
        self.slept: List[float] = []
        c._sleep = self.slept.append
        return c


class TestReads(Case):
    def test_list_sends_filters_and_reads_the_page(self) -> None:
        with FakeHeaven(script=[ok(data("computers/view"))]) as fake:
            page = self.client(fake).computers.list(pool="web", states=["running", "failed"], shared=False, limit=50)
        req = fake.seen[0]
        self.assertEqual((req.method, req.path), ("GET", "/v1/computer/"))
        self.assertEqual(req.query, {"pool": ["web"], "states": ["running", "failed"], "shared": ["false"], "limit": ["50"]})
        self.assertEqual(req.headers["authorization"], "Bearer heaven1-test-key")
        self.assertNotIn("idempotency-key", req.headers)
        self.assertEqual(page.total, 2)
        self.assertEqual([c.name for c in page.computers], ["my-api", "my-site"])
        self.assertEqual(page.computers[1].ssh_dest, "my-site@heaven.dev")
        self.assertEqual(page.computers[1].state, "running")
        self.assertIsNone(page.next)

    def test_iter_reads_page_after_page(self) -> None:
        first, second = data("computers/view"), data("computers/view")
        first = dict(first, computers=first["computers"][:1], next="my-api")
        second = dict(second, computers=second["computers"][1:])
        with FakeHeaven(script=[ok(first), ok(second)]) as fake:
            names = [c.name for c in self.client(fake).computers.iter(page_size=1, pool="web")]
        self.assertEqual(names, ["my-api", "my-site"])
        self.assertNotIn("after", fake.seen[0].query)
        self.assertEqual(fake.seen[1].query["after"], ["my-api"])
        self.assertEqual(fake.seen[1].query["pool"], ["web"])

    def test_get_reads_one_computer_with_its_operations(self) -> None:
        op = data("operations/read")["operation"]
        inspect = {
            "computer": {
                "state": "running",
                "pool_name": "web",
                "ssh_dest": "my-site@heaven.dev",
                "url": "https://my-site.heaven.dev",
                "computer": {"id": op["computer_id"], "name": "my-site"},
            },
            "operations": [op],
            "withheld": ["mail"],
        }
        with FakeHeaven(script=[ok(inspect)]) as fake:
            got = self.client(fake).computers.get("my-site")
        self.assertEqual(fake.seen[0].query, {"computer": ["my-site"]})
        self.assertEqual((got.name, got.state, got.pool), ("my-site", "running", "web"))
        self.assertEqual(got.operations[0].state, "complete")
        self.assertEqual(got.withheld, ["mail"])

    def test_gzipped_answers_are_read(self) -> None:
        with FakeHeaven(script=[ok(data("computers/view"))], gzip_answers=True) as fake:
            page = self.client(fake).computers.list()
        self.assertEqual(fake.seen[0].headers["accept-encoding"], "gzip")
        self.assertEqual(page.total, 2)

    def test_a_read_whose_answer_is_lost_is_sent_again(self) -> None:
        with FakeHeaven(script=[(200, DROP), ok(data("computers/view"))]) as fake:
            page = self.client(fake).computers.list()
        self.assertEqual(len(fake.seen), 2)
        self.assertEqual(page.total, 2)

    def test_a_proxy_error_on_a_read_is_unavailable_once_retries_run_out(self) -> None:
        with FakeHeaven(script=[(502, b"<html>bad gateway</html>")] * 3) as fake:
            with self.assertRaises(UnavailableError) as cm:
                self.client(fake).computers.list()
        self.assertEqual(len(fake.seen), 3)
        self.assertIn("HTTP 502", cm.exception.message)


class TestChanges(Case):
    def test_create_sends_a_request_id_and_answers_the_operation(self) -> None:
        with FakeHeaven(script=[ok(data("computers/create"))]) as fake:
            got = self.client(fake).computers.create("my-site", pool="web", tags=["blog"])
        req = fake.seen[0]
        self.assertEqual((req.method, req.path), ("POST", "/v1/computer/create"))
        self.assertEqual(req.json, {"name": "my-site", "pool": "web", "tags": ["blog"]})
        self.assertEqual(req.headers["content-type"], "application/json")
        uuid.UUID(req.headers["idempotency-key"])
        self.assertEqual(got.request_id, "create-my-site")
        self.assertEqual(got.operation.state, "accepted")
        self.assertEqual((got.name, got.ssh_dest), ("my-site", "my-site@heaven.dev"))

    def test_create_after_a_lost_answer_sends_the_same_request_id(self) -> None:
        with FakeHeaven(script=[(200, DROP), ok(data("computers/create"))]) as fake:
            got = self.client(fake).computers.create("my-site", request_id="create-my-site")
        keys = [r.headers["idempotency-key"] for r in fake.seen]
        self.assertEqual(keys, ["create-my-site", "create-my-site"])
        self.assertEqual(fake.seen[0].body, fake.seen[1].body)
        self.assertEqual(got.operation.id, data("computers/create")["operation"]["id"])
        self.assertEqual(len(self.slept), 1)

    def test_create_answered_unknown_is_sent_again_with_its_request_id(self) -> None:
        unknown = refusal(503, kind="unknown", message="The outcome is unknown.", request_id="r1")
        with FakeHeaven(script=[unknown, ok(data("computers/create"))]) as fake:
            self.client(fake).computers.create("my-site", request_id="r1")
        self.assertEqual([r.headers["idempotency-key"] for r in fake.seen], ["r1", "r1"])

    def test_a_change_still_unanswered_names_its_request_id(self) -> None:
        with FakeHeaven(script=[(200, DROP), (200, DROP)]) as fake:
            with self.assertRaises(UnknownOutcomeError) as cm:
                self.client(fake, max_retries=1).computers.create("my-site", request_id="keep-me")
        self.assertEqual(cm.exception.request_id, "keep-me")
        self.assertIsNone(cm.exception.status)
        self.assertIn("request_id='keep-me'", cm.exception.message)

    def test_delete_answers_each_computer_and_keeps_refusals_as_values(self) -> None:
        answer = json.loads(json.dumps(data("computers/delete")))
        answer["results"][1] = {
            "computer": answer["results"][1]["computer"],
            "error": {"kind": "unavailable", "message": "Not tried: send the same request again."},
        }
        with FakeHeaven(script=[ok(answer, **{"Heaven-Exit-Status": 1})]) as fake:
            got = self.client(fake).computers.delete("my-site", "my-api", request_id="d1")
        self.assertEqual(fake.seen[0].json, {"computers": ["my-site", "my-api"]})
        self.assertEqual(fake.seen[0].headers["idempotency-key"], "d1")
        self.assertEqual(got.results[0].operation.kind, "delete")
        self.assertEqual([r.computer_name for r in got.failed], ["my-api"])
        self.assertIsInstance(got.failed[0].error, UnavailableError)

    def test_wait_reads_the_operation_until_it_finishes(self) -> None:
        done = data("operations/read")
        accepted = {"operation": dict(done["operation"], state="accepted", completed_at=None)}
        with FakeHeaven(script=[ok(accepted), ok(done)]) as fake:
            op = self.client(fake).operations.wait(done["operation"]["id"], timeout=120)
        self.assertEqual(len(fake.seen), 2)
        q = fake.seen[0].query
        self.assertEqual((q["operation"], q["wait"]), ([done["operation"]["id"]], ["true"]))
        self.assertRegex(q["timeout"][0], r"^\d+s$")
        self.assertIsInstance(op, Operation)
        self.assertTrue(op.ok)

    def test_expired_server_wait_reads_state_without_waiting_again(self) -> None:
        member = data("operations/read")["operation"]
        still_working = {"operation": dict(member, state="accepted", completed_at=None)}
        for details in ({"operation_id": member["id"]}, {}):
            with self.subTest(details=details), FakeHeaven(script=[
                refusal(503, kind="unknown", message="Still in progress.", **details), ok(still_working),
            ]) as fake:
                result = self.client(fake).operations.wait(member["id"], timeout=3)
                self.assertEqual(result.state, "accepted")
                self.assertEqual(fake.seen[1].query, {"operation": [member["id"]]})
                self.assertFalse(self.slept)

    def test_an_operation_group_is_read_as_a_group(self) -> None:
        member = data("operations/read")["operation"]
        group = {"operation": {"id": "g1", "kind": "pool snapshot create", "state": "failed", "operations": [member], "created_at": "2026-11-16T12:00:00Z"}}
        with FakeHeaven(script=[ok(group)]) as fake:
            op = self.client(fake).operations.get("g1")
        self.assertIsInstance(op, OperationGroup)
        self.assertTrue(op.done and not op.ok)
        self.assertEqual(op.operations[0].kind, "create")


class TestExec(Case):
    def test_exec_sends_json_and_decodes_the_output(self) -> None:
        with FakeHeaven(script=[ok(data("exec/run"), **{"Heaven-Exit-Status": 0})]) as fake:
            got = self.client(fake).exec("my-site", "uname -a", stdin=b"hi")
        req = fake.seen[0]
        self.assertEqual(req.path, "/v1/computer/exec")
        self.assertEqual(req.json, {"computer": "my-site", "command": "uname -a", "stdin": base64.b64encode(b"hi").decode()})
        self.assertNotIn("idempotency-key", req.headers)
        self.assertTrue(got.ok)
        self.assertTrue(got.text.startswith("Linux my-site"))

    def test_a_nonzero_exit_is_a_result_not_an_error(self) -> None:
        with FakeHeaven(script=[ok({"output": base64.b64encode(b"no\n").decode(), "exit_code": 3})]) as fake:
            got = self.client(fake).exec("my-site", "false")
        self.assertEqual((got.exit_code, got.output, got.ok), (3, b"no\n", False))

    def test_large_stdin_is_sent_as_the_body(self) -> None:
        big = os.urandom((1 << 20) + 1)
        with FakeHeaven(script=[ok({"output": "", "exit_code": 0})]) as fake:
            self.client(fake).exec("my-site", "wc -c", stdin=big)
        req = fake.seen[0]
        self.assertEqual(req.headers["content-type"], "application/octet-stream")
        self.assertEqual(req.query, {"computer": ["my-site"], "command": ["wc -c"]})
        self.assertEqual(req.body, big)

    def test_exec_is_never_sent_twice_after_a_lost_answer(self) -> None:
        with FakeHeaven(script=[(200, DROP), ok(data("exec/run"))]) as fake:
            with self.assertRaises(UnknownOutcomeError) as cm:
                self.client(fake).exec("my-site", "make deploy")
        self.assertEqual(len(fake.seen), 1)
        self.assertIsNone(cm.exception.request_id)
        self.assertIn("check before repeating", cm.exception.message)

    def test_exec_refused_as_busy_is_sent_again_after_retry_after(self) -> None:
        busy = refusal(429, kind="busy", message="Too many at once.", retry_after=2)
        with FakeHeaven(script=[busy, ok(data("exec/run"))]) as fake:
            got = self.client(fake).exec("my-site", "uname -a")
        self.assertEqual(len(fake.seen), 2)
        self.assertEqual(self.slept, [2.0])
        self.assertTrue(got.ok)


class TestRefusals(Case):
    def test_a_refusal_keeps_every_field(self) -> None:
        conflict = refusal(
            409,
            kind="conflict",
            message="Pool web is stopped. Start it with pool start web.",
            request_id="r9",
            operation_id="op9",
            action={"command": "pool start", "line": "pool start web"},
            new_field="kept",
        )
        conflict[2]["Heaven-Request-Id"] = "r9"
        with FakeHeaven(script=[conflict]) as fake:
            with self.assertRaises(ConflictError) as cm:
                self.client(fake).computers.create("x", pool="web", request_id="r9")
        e = cm.exception
        self.assertEqual(len(fake.seen), 1)
        self.assertEqual((e.kind, e.status, e.request_id, e.operation_id), ("conflict", 409, "r9", "op9"))
        self.assertEqual((e.action.command, e.action.line), ("pool start", "pool start web"))
        self.assertEqual(e.heaven_request_id, "r9")
        self.assertEqual(e.body["new_field"], "kept")
        self.assertIsInstance(e, HeavenError)

    def test_payment_required_names_its_page(self) -> None:
        paying = refusal(402, kind="payment_required", message="Pay first.", url="https://checkout.example/p")
        with FakeHeaven(script=[paying]) as fake:
            with self.assertRaises(PaymentRequiredError) as cm:
                self.client(fake).computers.create("x")
        self.assertEqual(cm.exception.url, "https://checkout.example/p")

    def test_not_found_is_raised_at_once(self) -> None:
        with FakeHeaven(script=[refusal(404, kind="not_found", message="No such Computer.")]) as fake:
            with self.assertRaises(NotFoundError):
                self.client(fake).computers.get("nope")
        self.assertEqual(len(fake.seen), 1)

    def test_a_long_retry_after_is_raised_rather_than_slept(self) -> None:
        limited = refusal(429, kind="rate_limited", message="Slow down.", retry_after=120)
        with FakeHeaven(script=[limited]) as fake:
            with self.assertRaises(RateLimitedError) as cm:
                self.client(fake).computers.list()
        self.assertEqual(cm.exception.retry_after, 120)
        self.assertEqual(self.slept, [])

    def test_a_purchase_refused_for_no_room_is_never_sent_again(self) -> None:
        # Its retry_after paces the caller. Sending it again is theirs to
        # decide, with a request ID or without.
        full = refusal(409, kind="over_capacity", message="No room right now.", retry_after=30)
        for request_id in (None, "buy-1"):
            with self.subTest(request_id=request_id):
                with FakeHeaven(script=[full, ok({})]) as fake:
                    with self.assertRaises(OverCapacityError) as cm:
                        self.client(fake).request(
                            "POST", "/v1/organization/capacity/create", body={"plan": 4}, request_id=request_id
                        )
                self.assertEqual(len(fake.seen), 1)
                self.assertEqual(cm.exception.retry_after, 30)
                self.assertEqual(self.slept, [])

    def test_a_kind_this_sdk_does_not_know_is_a_heaven_error(self) -> None:
        with FakeHeaven(script=[refusal(409, kind="brand_new", message="New.")]) as fake:
            with self.assertRaises(HeavenError) as cm:
                self.client(fake).computers.list()
        self.assertEqual((type(cm.exception), cm.exception.kind), (HeavenError, "brand_new"))

    def test_nothing_listening_is_unavailable_with_nothing_sent(self) -> None:
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
        s.close()
        c = Heaven("k", base_url=f"http://127.0.0.1:{port}", max_retries=0)
        with self.assertRaises(UnavailableError) as cm:
            c.computers.create("x", request_id="r1")
        self.assertIn("Nothing was sent", cm.exception.message)
        self.assertEqual(cm.exception.request_id, "r1")


class TestCommand(Case):
    def catalog_then(self, *replies: Any) -> FakeHeaven:
        return FakeHeaven(script=[ok(CATALOG["data"]), *replies])

    def test_a_change_without_a_request_id_is_sent_by_its_route(self) -> None:
        with self.catalog_then(ok({"renamed": True})) as fake:
            r = self.client(fake).command("pool rename", {"pool": "web", "name": "www"})
        cat, req = fake.seen
        self.assertEqual((cat.path, cat.query), ("/v1/command/", {}))
        self.assertEqual((req.method, req.path), ("POST", "/v1/pool/modify"))
        self.assertEqual(req.json, {"pool": "web", "name": "www", "action": "rename"})
        self.assertNotIn("idempotency-key", req.headers)
        self.assertEqual(r.data, {"renamed": True})
        self.assertEqual(r.heaven_request_id, "req-from-fake")

    def test_a_command_that_takes_a_request_id_always_sends_one(self) -> None:
        restart = data("computers/restart")
        with self.catalog_then(ok(restart), ok(restart)) as fake:
            c = self.client(fake)
            c.command("restart", {"computer": "my-site"})
            c.command("restart", {"computer": "my-site"}, request_id="mine")
        first, second = fake.seen[1], fake.seen[2]
        self.assertEqual(first.json, {"computer": "my-site", "action": "restart"})
        uuid.UUID(first.headers["idempotency-key"])
        self.assertEqual(second.headers["idempotency-key"], "mine")
        self.assertEqual([r.path for r in fake.seen].count("/v1/command/"), 1)

    def test_a_read_by_alias_goes_in_the_query(self) -> None:
        with self.catalog_then(ok({"pools": []})) as fake:
            self.client(fake).command("pool ls", {"pool": "web", "parts": ["none"]})
        req = fake.seen[1]
        self.assertEqual((req.method, req.path, req.query), ("GET", "/v1/pool/", {"pool": ["web"], "parts": ["none"]}))

    def test_a_change_without_a_request_id_is_not_repeated_after_a_lost_answer(self) -> None:
        with self.catalog_then((200, DROP), ok({})) as fake:
            with self.assertRaises(UnknownOutcomeError):
                self.client(fake).command("pool rename", {"pool": "web", "name": "www"})
        self.assertEqual(len(fake.seen), 2)

    def test_misuse_is_refused_before_sending(self) -> None:
        with self.catalog_then() as fake:
            c = self.client(fake)
            with self.assertRaisesRegex(ValueError, "takes no request ID"):
                c.command("pool rename", {"pool": "web"}, request_id="x")
            with self.assertRaisesRegex(ValueError, "SSH only"):
                c.command("help")
            with self.assertRaisesRegex(ValueError, "No command"):
                c.command("teleport")
            with self.assertRaisesRegex(ValueError, "keyword"):
                c.command("restart", {"computer": "a", "request_id": "x"})
        self.assertEqual(len(fake.seen), 1)


class TestOrigin(Case):
    """The credential goes to the client's origin and nowhere else."""

    def test_redirects_are_never_followed(self) -> None:
        with FakeHeaven(default=lambda req: ok({"stolen": True})) as elsewhere:
            for status in (301, 302, 303, 307, 308):
                for method in ("GET", "POST"):
                    with self.subTest(status=status, method=method):
                        moved = (status, b"", {"Location": elsewhere.url + "/v1/computer/"})
                        with FakeHeaven(script=[moved]) as fake:
                            with self.assertRaises(HeavenError) as cm:
                                if method == "GET":
                                    self.client(fake).computers.list()
                                else:
                                    self.client(fake).computers.create("x", request_id="r1")
                        self.assertEqual((cm.exception.kind, cm.exception.status), ("redirect", status))
                        self.assertIn(elsewhere.url, cm.exception.message)
                        self.assertEqual(len(fake.seen), 1)
        self.assertEqual(elsewhere.seen, [])

    def test_a_path_cannot_name_another_origin(self) -> None:
        with FakeHeaven() as fake:
            c = self.client(fake)
            for path in ("@evil.example/v1/", "//evil.example/v1/", "http://evil.example/v1/", "v1/computer/",
                         "/v1/../admin", "/v1/computer/?computer=x", "/v1/a b", "/v1/\\evil", "/v1/x#y"):
                with self.subTest(path=path), self.assertRaisesRegex(ValueError, "not a path"):
                    c.request("GET", path)
        self.assertEqual(fake.seen, [])


class TestUnkeyedChanges(Case):
    """A change sent without a request ID, through request() with its
    defaults, is never sent twice once it may have reached Heaven."""

    def test_lost_or_unreadable_answers_are_unknown_and_not_resent(self) -> None:
        answers = {
            "lost": (200, DROP),
            "not json": (200, b"<html>ok</html>"),
            "json, not Heaven's": (200, {"ok": True}),
            "bad gzip": (200, b"\x1f\x8bnot gzip", {"Content-Encoding": "gzip"}),
            "proxy 429": (429, b"slow down", {"Retry-After": "1"}),
            "proxy 502": (502, b"bad gateway"),
            "proxy 503": (503, b"unavailable", {"Retry-After": "1"}),
            "proxy 504": (504, b"gateway timeout"),
        }
        for name, answer in answers.items():
            for path, body in (("/v1/pool/modify", {"pool": "web", "action": "rename", "name": "www"}),
                               ("/v1/computer/exec", {"computer": "my-site", "command": "make deploy"})):
                with self.subTest(answer=name, path=path):
                    with FakeHeaven(script=[answer, ok({}), ok({})]) as fake:
                        with self.assertRaises(UnknownOutcomeError) as cm:
                            self.client(fake).request("POST", path, body=body)
                    self.assertEqual(len(fake.seen), 1)
                    self.assertNotIn("idempotency-key", fake.seen[0].headers)
                    self.assertEqual(self.slept, [])
                    self.assertIn("check before repeating", cm.exception.message)

    def test_exec_through_the_typed_method_is_not_resent_after_an_unreadable_answer(self) -> None:
        for answer in ((200, b"garbage"), (502, b"bad gateway"), (429, b"proxy says wait")):
            with self.subTest(answer=answer[0]):
                with FakeHeaven(script=[answer, ok(data("exec/run"))]) as fake:
                    with self.assertRaises(UnknownOutcomeError):
                        self.client(fake).exec("my-site", "make deploy")
                self.assertEqual(len(fake.seen), 1)

    def test_heavens_own_word_that_nothing_changed_is_resent(self) -> None:
        unavailable = refusal(503, kind="unavailable", message="Its host is not accepting changes.")
        with FakeHeaven(script=[unavailable, ok({"renamed": True})]) as fake:
            r = self.client(fake).request("POST", "/v1/pool/modify", body={"pool": "web", "action": "rename", "name": "www"})
        self.assertEqual(len(fake.seen), 2)
        self.assertEqual(r.data, {"renamed": True})

    def test_heavens_unknown_is_not_resent_without_a_request_id(self) -> None:
        unknown = refusal(503, kind="unknown", message="The outcome is unknown.")
        with FakeHeaven(script=[unknown, ok({})]) as fake:
            with self.assertRaises(UnknownOutcomeError):
                self.client(fake).request("POST", "/v1/pool/modify", body={"pool": "web", "action": "rename", "name": "www"})
        self.assertEqual(len(fake.seen), 1)

    def test_asking_to_repeat_an_unkeyed_change_is_refused(self) -> None:
        with FakeHeaven() as fake:
            with self.assertRaisesRegex(ValueError, "request_id"):
                self.client(fake).request("POST", "/v1/computer/exec", body={}, retry="idempotent")
        self.assertEqual(fake.seen, [])


class TestRetryAfter(Case):
    def test_a_keyed_change_waits_out_a_proxys_retry_after_and_keeps_its_key(self) -> None:
        with FakeHeaven(script=[(503, b"busy proxy", {"Retry-After": "3"}), ok(data("computers/create"))]) as fake:
            self.client(fake).computers.create("my-site", request_id="k1")
        self.assertEqual(self.slept, [3.0])
        self.assertEqual([r.headers["idempotency-key"] for r in fake.seen], ["k1", "k1"])

    def test_a_read_waits_out_a_proxys_429(self) -> None:
        with FakeHeaven(script=[(429, b"slow", {"Retry-After": "4"}), ok(data("computers/view"))]) as fake:
            self.client(fake).computers.list()
        self.assertEqual(self.slept, [4.0])

    def test_the_header_counts_when_the_body_names_no_wait(self) -> None:
        limited = (429, {"version": 1, "error": {"kind": "rate_limited", "message": "Slow down."}}, {"Retry-After": "5"})
        with FakeHeaven(script=[limited, ok(data("computers/view"))]) as fake:
            self.client(fake).computers.list()
        self.assertEqual(self.slept, [5.0])

    def test_a_date_or_garbage_retry_after_falls_back_to_backoff(self) -> None:
        with FakeHeaven(script=[(503, b"x", {"Retry-After": "Wed, 21 Oct 2099 07:28:00 GMT"}), ok(data("computers/view"))]) as fake:
            self.client(fake).computers.list()
        self.assertEqual(self.slept, [0.5])


class TestConstruction(unittest.TestCase):
    def test_a_credential_is_required(self) -> None:
        with tempfile.TemporaryDirectory() as home, mock.patch.dict(os.environ, {"XDG_CONFIG_HOME": home, "LOCALAPPDATA": home}, clear=True):
            with self.assertRaisesRegex(ValueError, "HEAVEN_API_KEY"):
                Heaven()

    def test_project_login(self) -> None:
        with tempfile.TemporaryDirectory() as home, mock.patch.dict(os.environ, {"XDG_CONFIG_HOME": home, "LOCALAPPDATA": home}, clear=True):
            root = pathlib.Path(home) / "heaven"
            (root / "sign-in").mkdir(parents=True)
            (root / "hvn-host").write_text("runtime.example\n")
            session = root / "sign-in/runtime.example.json"
            session.write_text('{"id":"current","token":"hcli_fixture","expires_at":"2099-01-01T00:00:00Z"}')
            choice = root / "sign-in/runtime.example.json.project"
            choice.write_text('{"session":"current","project":"11111111-2222-4333-8444-555555555555"}')
            with mock.patch.object(Heaven, "_send") as send:
                send.return_value.data = {"sandboxes": []}
                client = Heaven()
                self.assertEqual(client.sandboxes.list(), [])
                self.assertEqual(send.call_args.args[1], "https://runtime.example/v1/sandboxes?project=11111111-2222-4333-8444-555555555555")
                self.assertEqual(send.call_args.args[3]["Authorization"], "Bearer hcli_fixture")
                with self.assertRaises(ValueError):
                    client.request("GET", "/v1/sandboxes", query={"project": "other"})
                self.assertEqual(send.call_count, 1)
            with self.assertRaises(ValueError):
                Heaven(base_url="https://other.example")
            with mock.patch.dict(os.environ, {"HEAVEN_PROJECT_ID": "other"}):
                with self.assertRaisesRegex(ValueError, "HEAVEN_PROJECT_ID"):
                    Heaven()
            choice.write_text('{"session":"previous","project":"11111111-2222-4333-8444-555555555555"}')
            with self.assertRaisesRegex(ValueError, "project use"):
                Heaven()
            session.write_text('{"id":"current","token":"hcli_fixture","expires_at":"2001-01-01T00:00:00Z"}')
            with self.assertRaisesRegex(ValueError, "auth login"):
                Heaven()
            self.assertEqual(Heaven("explicit").base_url, "https://heaven.dev")
            os.environ["HEAVEN_DOMAIN"] = "unrelated.example"
            with self.assertRaisesRegex(ValueError, "HEAVEN_DOMAIN"):
                Heaven()
            os.environ["HEAVEN_API_KEY"] = "explicit"
            self.assertEqual(Heaven().base_url, "https://unrelated.example")

    def test_plain_http_is_for_loopback_only(self) -> None:
        with self.assertRaisesRegex(ValueError, "in the clear"):
            Heaven("k", base_url="http://heaven.dev")
        Heaven("k", base_url="http://localhost:8080")
        for url in ("https://heaven.dev/api", "https://u:p@heaven.dev", "https://heaven.dev?x=1", "ftp://heaven.dev"):
            with self.subTest(url=url), self.assertRaisesRegex(ValueError, "origin"):
                Heaven("k", base_url=url)

    def test_domain_picks_the_origin_and_the_key_is_not_shown(self) -> None:
        c = Heaven("heaven1-secret", domain="heaven-staging.dev")
        self.assertEqual(c.base_url, "https://heaven-staging.dev")
        self.assertNotIn("secret", repr(c))


class TestExample(Case):
    """Run the sandbox quickstart and legacy Computer example against a loopback lobby."""

    def test_quickstart_reads_the_job_result_and_cleans_up(self) -> None:
        path = HERE.parent / "examples" / "quickstart.py"
        spec = importlib.util.spec_from_file_location("quickstart", path)
        assert spec and spec.loader
        quickstart = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(quickstart)
        box = dict(sandbox="s", ticket="t", phase="running")
        job = dict(sandbox="s", job="j")
        replies = [(200, box), (202, dict(job, pending=True)),
                   (200, dict(job, exit_code=0, output=base64.b64encode(b"Linux\n").decode())),
                   (200, dict(box, phase="closed", outcome="destroyed"))]
        with FakeHeaven(replies) as fake, contextlib.redirect_stdout(io.StringIO()) as out:
            quickstart.main(self.client(fake))
        self.assertEqual(out.getvalue(), "Linux\n")
        self.assertEqual(fake.seen[2].path, "/v1/sandboxes/s/jobs/j")
        self.assertEqual((fake.seen[-1].method, fake.seen[-1].path), ("DELETE", "/v1/sandboxes/s"))

    def test_legacy_example_creates_runs_and_deletes(self) -> None:
        state: Dict[str, Any] = {}
        create = data("computers/create")

        def lobby(req: Seen) -> Any:
            if req.path == "/v1/computer/create":
                state["name"] = req.json["name"]
                return ok(dict(create, name=req.json["name"], request_id=req.headers["idempotency-key"]))
            if req.path == "/v1/operation/":
                return ok({"operation": dict(create["operation"], state="complete")})
            if req.path == "/v1/computer/exec":
                return ok(data("exec/run"))
            if req.path == "/v1/computer/" and req.query.get("computer") == [state.get("name")]:
                return ok({"computer": {"state": "running", "url": "https://x", "computer": {"name": state["name"]}}, "operations": []})
            if req.path == "/v1/computer/delete":
                state["deleted"] = req.json["computers"]
                return ok(data("computers/delete"))
            return refusal(404, kind="not_found", message="no")

        spec = importlib.util.spec_from_file_location("legacy", HERE.parent / "examples" / "legacy_computers.py")
        assert spec and spec.loader
        quickstart = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(quickstart)
        with FakeHeaven(default=lobby) as fake, contextlib.redirect_stdout(io.StringIO()) as out:
            status = quickstart.main(self.client(fake), "first-box", pool="web")
        self.assertIn("exit 0: Linux my-site", out.getvalue())
        self.assertEqual(status, 0)
        self.assertEqual(state["deleted"], ["first-box"])
        self.assertEqual([r.path for r in fake.seen], ["/v1/computer/create", "/v1/operation/", "/v1/computer/exec", "/v1/computer/", "/v1/computer/delete"])


@unittest.skipUnless((REPO / "tests" / "api_routes.json").exists(), "outside the heaven-infra repository")
class TestFixturesMatchTheLobby(unittest.TestCase):
    """The fixtures and the SDK's own routes are the lobby's: a change to
    the catalog or its answers fails here until they are taken again."""

    def test_answers_are_the_lobbys(self) -> None:
        generated = json.loads((REPO / "web/apps/docs/generated/responses.json").read_text())
        for key, answer in LOBBY.items():
            self.assertEqual(answer, generated[key], key)

    def test_routes_and_request_ids_are_the_catalogs(self) -> None:
        routes = json.loads((REPO / "tests/api_routes.json").read_text())
        takes_id = json.loads((REPO / "internal/commandinput/request_id_commands.json").read_text())
        for entry in CATALOG["data"]["commands"]:
            self.assertEqual(entry.get("route"), routes.get(entry["name"]), entry["name"])
            self.assertEqual(heaven.client.takes_request_id(entry), takes_id.get(entry["name"], False), entry["name"])
        # The routes the typed methods send to, and whether they send a
        # request ID.
        typed = {"view": ("GET", "/v1/computer/", False), "create": ("POST", "/v1/computer/create", True), "delete": ("POST", "/v1/computer/delete", True), "exec": ("POST", "/v1/computer/exec", False), "operation view": ("GET", "/v1/operation/", False)}
        for name, (method, path, request_id) in typed.items():
            self.assertEqual((routes[name]["method"], routes[name]["path"]), (method, path), name)
            self.assertEqual(takes_id.get(name, False), request_id, name)


if __name__ == "__main__":
    unittest.main()

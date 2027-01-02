"""The public calls against the examples that heaven-sdkgen writes beside
every SDK: what goes out for them, and what comes back from their answers."""
import asyncio
import base64
import copy
import inspect
import json
import pathlib
import typing
import unittest

from fake_heaven import HeavenTest

from heaven import HeavenError, _contract, _wire

FIXTURE = json.loads((pathlib.Path(__file__).parent / "contract.json").read_text(encoding="utf-8"))
OPERATIONS = {o["operation"]: o for o in FIXTURE["operations"]}
CASES = [c for c in FIXTURE["cases"] if c["operation"] not in ("templates", "feedback")]
# What a newer Heaven could add to an answer.
FUTURE = {"from_the_future": {"a": [1, None]}, "restarted_at": "2026-12-22T10:01:00Z"}


def labels(text):
    return dict(pair.split(":", 1) for pair in text.split(",")) if text else None


def execute(api, box, ids, command, encoding=None, stdin=None, job=None, wait_seconds=0, **fields):
    # The idempotency key is the job's ID, so the job field says nothing more.
    stdin = base64.b64decode(stdin) if encoding else stdin
    return box.exec(command, stdin=stdin, wait=bool(wait_seconds), idempotency_key=job, **fields)


def give(api, box, ids, data=b"", end=False, offset=0):
    if not data and not end:
        return box.result(ids["job"]).stdin_offset()
    if data:
        return box.result(ids["job"]).write_stdin(data, offset=offset)
    begun = box.exec("cat", stdin_open=True, wait=False)
    begun.write_stdin(b"x" * offset)
    return begun.close_stdin()


# The public call for each operation. ``box`` is the sandbox sb_example.
CALLS = {
    "project_info": lambda api, box, ids: api.project(),
    "list": lambda api, box, ids, state=None, label=None, **_: api.list(state=state and state.split(","), labels=labels(label)),
    "status": lambda api, box, ids: api.get(ids["sandbox"]),
    "run": lambda api, box, ids: api.get_run(ids["run"]),
    "create": lambda api, box, ids, **fields: api.create(wait=False, **fields),
    "snapshot": lambda api, box, ids, snapshot: box.snapshot(snapshot),
    "snapshots": lambda api, box, ids: api.snapshots(),
    "delete_snapshot": lambda api, box, ids: api.delete_snapshot(ids["snapshot"]),
    "fork": lambda api, box, ids, source_run=None, **fields: box.fork(wait=False, **fields),
    "stop": lambda api, box, ids: box.stop(wait=False),
    "start": lambda api, box, ids, **fields: box.start(wait=False, **fields),
    "pause": lambda api, box, ids: box.pause(wait=False),
    "resume": lambda api, box, ids, **fields: box.resume(wait=False, **fields),
    "update": lambda api, box, ids, **fields: box.update(**fields),
    "cancel": lambda api, box, ids: box.cancel(),
    "delete": lambda api, box, ids, wait_seconds=None: box.delete(wait=wait_seconds is not None),
    "exec": execute,
    "result": lambda api, box, ids: box.result(ids["job"]),
    "jobs": lambda api, box, ids, **_: [*box.jobs.list()],
    "logs": lambda api, box, ids, after, wait_seconds: next(iter(box.result(ids["job"]).stream(after))),
    "cancel_job": lambda api, box, ids, force: box.result(ids["job"]).cancel(force=force, wait=False),
    "input": give,
    "upload": lambda api, box, ids, path, content: box.write_file(path, content),
    "download": lambda api, box, ids, path: box.read_file(path),
    "preview": lambda api, box, ids, port, **fields: box.preview(port, **fields),
    "previews": lambda api, box, ids: box.previews(),
    "withdraw": lambda api, box, ids, name, revision: box.withdraw(name, revision),
    "wallet": lambda api, box, ids: api.wallet(),
    "storage": lambda api, box, ids: box.storage(),
    "transfer": lambda api, box, ids, transfer, **fields: box.transfer(transfer, **fields),
    "fs_list": lambda api, box, ids, path, **_: box.fs.list(path),
    "fs_search": lambda api, box, ids, path, query, **_: box.fs.search(path, query),
    "fs_stat": lambda api, box, ids, path: box.fs.stat(path),
    "fs_exists": lambda api, box, ids, path: box.fs.exists(path),
    "fs_mkdir": lambda api, box, ids, path, parents: box.fs.mkdir(path, parents=parents),
    "fs_remove": lambda api, box, ids, path: box.fs.remove(path),
    "fs_rename": lambda api, box, ids, path, to: box.fs.rename(path, to),
    "fs_edit": lambda api, box, ids, path, old_text, new_text, **more: box.fs.edit(path, old_text, new_text, **more),
}
# Operations without a public method, and why. A new operation fails the tests
# until it is in one of the two.
WITHOUT = {
    "templates": "client.request reads them. A sandbox needs a template only for its exact image.",
    "feedback": "People send it with the CLI and agents over MCP.",
}
# The fields that no public call sends. A new one fails the tests until a call
# offers it or it is named here.
UNSENT = {
    # These wait in requests of their own, which a lost answer cannot repeat.
    **dict.fromkeys(("status", "create", "fork", "start", "stop", "pause", "resume"), {"wait_seconds"}),
    "exec": {"job"},  # the idempotency key
    "snapshots": {"limit", "cursor"},  # it reads every page by itself
}
# The lists, which are read page by page, and what holds the entries of each.
LISTS = {"list": "sandboxes", "jobs": "jobs", "fs_list": "entries", "fs_search": "entries"}
# The SDK refuses this one, because it could not say where the next input goes.
REFUSED = "open input after its first bytes"


def named(case):
    return f"{case['operation']}, {case['name']}"


def fields_of(case):
    fields = {k: v for k, v in case["fields"].items() if k not in UNSENT.get(case["operation"], ()) or k == "job"}
    if "data" in fields:
        fields["data"] = base64.b64decode(fields["data"])
    if "content" in case["request"]:
        fields["content"] = base64.b64decode(case["request"]["content"])
    return fields


def expected(case):
    """The request of an example, with what the SDK chooses by itself."""
    operation, request = case["operation"], copy.deepcopy(case["request"])
    query, body = request["query"], request.get("body")
    for fields in filter(None, (query, body)):
        for name in UNSENT.get(operation, ()):
            fields.pop(name, None)
    if operation in ("list", "jobs"):
        query["limit"] = "200"
    elif operation in ("fs_list", "fs_search"):
        body["limit"] = 200
    elif operation in ("snapshot", "fork"):
        body["source_run"] = "run_example"
    elif operation == "preview":
        body.setdefault("visibility", "private")
    elif operation == "input":
        # The end goes alone, once all of the input has arrived.
        body.update(data=body.get("data", ""), end=not body.get("data") and body.get("end", False))
    return {"method": request["method"], "path": request["path"], "query": query, "body": body, "content": request.get("content")}


def answer_of(operation, **more):
    return {**next(c["answer"] for c in FIXTURE["cases"] if c["operation"] == operation), **more}


class ContractTest(HeavenTest):
    def setUp(self):
        super().setUp()
        # One for all the calls of a test, which are many.
        self.server = self.serve()

    def begin(self, answer, **options):
        self.server.answer = answer
        self.server.seen.clear()
        return self.server.client(**options).sandboxes

    def call(self, case, *replies, **options):
        """Make the public call of an example against a Heaven that gives
        ``replies`` and then always the last one. Returns what the call
        returned or raised, and the requests for the operation."""
        operation, asked, begin = case["operation"], [], case["fields"].get("cursor")

        def matches(r):
            request = case["request"]
            if (r.method, r.path) != (request["method"], request["path"]):
                return False
            return operation != "input" or not case["fields"].get("end") or "data" in case["fields"] or r.json["end"]

        def answer(r):
            if ready and matches(r):
                if begin and (r.query or r.json).get("cursor") is None:
                    # A cursor comes from the page before.
                    return 200, {LISTS[operation]: [], "next_cursor": begin}
                asked.append(r)
                if case["name"] == "less taken than sent" and len(asked) > 1:
                    return 200, answer_of("input", offset=r.json["offset"] + len(base64.b64decode(r.json["data"])))
                return replies[min(len(asked), len(replies)) - 1]
            if r.path.endswith("/input"):
                return 200, answer_of("input", offset=r.json["offset"] + len(base64.b64decode(r.json["data"])))
            if r.path.endswith("/exec") or "/jobs/" in r.path:
                return 200, answer_of("logs", state="running", exit_code=None, job="job_example")
            return 200, answer_of("status", sandbox="sb_example", run="run_example", state="stopped")

        ready = []
        api = self.begin(answer, **options)
        box = api.get("sb_example")
        ready.append(True)
        try:
            return CALLS[operation](api, box, case["ids"], **fields_of(case)), asked
        except (HeavenError, ValueError) as error:
            return error, asked

    def reply(self, case, **more):
        if "answer_bytes" in case:
            return 200, base64.b64decode(case["answer_bytes"])
        answer = {**case["answer"], **more}
        if case["operation"] in LISTS:  # read one page, and nothing after it
            answer.pop("next", None)
            answer["next_cursor"] = None
        return case["status"], answer

    def test_every_operation_and_every_field_has_a_public_call_or_is_known_to_have_none(self):
        self.assertEqual(set(OPERATIONS), set(CALLS) | set(WITHOUT))
        self.assertFalse(set(CALLS) & set(WITHOUT))
        sent = {name: set() for name in CALLS}
        for case in CASES:
            # Read every page here, also after an empty one.
            pages = [(200, case["answer"])] if case["operation"] in LISTS else []
            for r in self.call(case, *pages, self.reply(case))[1]:
                sent[case["operation"]] |= {*r.query, *(r.json if case["request"].get("body") is not None else {}), "content"}
        for operation, body in (*self.emptiest(), *self.waits()):
            sent[operation] |= set(body)
        for name in CALLS:
            offered = inspect.signature(getattr(_contract, name + "_request")).parameters.values()
            missing = {p.name for p in offered if p.kind is p.KEYWORD_ONLY} - sent[name] - UNSENT.get(name, set())
            self.assertFalse(missing, f"No public call sends these fields of {name}. Offer them or name them in UNSENT.")

    def test_public_calls_send_the_requests_of_the_examples(self):
        for case in CASES:
            with self.subTest(named(case)):
                result, asked = self.call(case, self.reply(case))
                if case["name"] == REFUSED:
                    self.assertIsInstance(result, ValueError)
                    self.assertEqual(asked, [])
                    continue
                r, raw = asked[0], "content" in case["request"]
                self.assertEqual({"method": r.method, "path": r.path, "query": r.query, "body": None if raw else r.json,
                                  "content": base64.b64encode(r.body).decode() if raw else None}, expected(case))
                self.assertEqual(len(asked), 2 if case["name"] == "less taken than sent" else 1)
                # A read has no key, although some are sent with POST.
                self.assertEqual(r.key is None, OPERATIONS[case["operation"]]["idempotency"] == "read")
                if "job" in case["fields"]:
                    self.assertEqual(r.key, case["fields"]["job"])
                self.assertEqual((r.headers["accept"], r.headers["authorization"]), ("application/json", "Bearer project-key"))

    def test_answers_arrive_whole_with_what_a_newer_heaven_adds(self):
        for case in CASES:
            if case["name"] == REFUSED:
                continue
            with self.subTest(named(case)):
                reply = self.reply(case, **FUTURE)
                result, asked = self.call(case, reply)
                self.check(case, result, reply[1], asked)

    def check(self, case, result, answer, asked):
        kind = OPERATIONS[case["operation"]].get("answer")
        reason = lambda found: (found.reason.code, found.reason.message) if found.reason else None
        given = tuple(answer["reason"].values()) if kind in ("Sandbox", "Job") and answer["reason"] else None
        if kind == "Sandbox":
            self.assertEqual(result.status, answer)
            self.assertEqual([result.id, result.name, result.state, result.run, result.labels, result.created_at, result.restarted_at],
                             [answer[k] for k in ("sandbox", "name", "state", "run", "labels", "created_at", "restarted_at")])
            self.assertEqual(reason(result), given)
        elif kind == "Job":
            self.assertEqual([result.id, result.state, result.exit_code, result.truncated, result.next],
                             [answer[k] for k in ("job", "state", "exit_code", "truncated", "next")])
            self.assertEqual([result.stdout_raw, result.stderr_raw],
                             [_contract.decoded(answer[k], answer["encoding"]) for k in ("stdout", "stderr")])
            self.assertEqual(reason(result), given)
        elif case["operation"] == "input":
            if case["name"].startswith("a command that has ended"):
                # The offset is only the one that was sent, so it proves nothing.
                self.assertEqual((result.code, result.job), ("stdin_closed", "job_example"))
            elif case["name"] == "less taken than sent":
                self.assertEqual((asked[1].json["offset"], base64.b64decode(asked[1].json["data"])), (4, b"\x00\x0a"))
                self.assertEqual(result, 6)
            else:
                self.assertEqual(result, None if case["fields"]["end"] else answer["offset"])
        elif case["operation"] == "transfer":
            self.assertEqual(result, {**answer, **({"data": b"\xff\x00\x0a"} if "data" in answer else {})})
        elif kind in ("SandboxPage", "PreviewList", "SnapshotList"):
            items = answer[{"SandboxPage": "sandboxes", "PreviewList": "previews", "SnapshotList": "snapshots"}[kind]]
            self.assertEqual([item.status if kind == "SandboxPage" else item for item in result], items)
        elif kind == "JobPage":
            self.assertEqual([(s.id, s.submitted_at, s.expired) for s in result],
                             [(j["job"], j["submitted_at"], j["expired"]) for j in answer["jobs"]])
        elif kind in ("FSPage", "FSStat"):
            entries = answer["entries"] if kind == "FSPage" else [answer["entry"]]
            self.assertEqual([vars(file) for file in (result if kind == "FSPage" else [result])], entries)
        elif kind in ("UploadResult", "WithdrawResult", "FSExists", "FSEditResult"):
            name = {"UploadResult": "bytes", "WithdrawResult": "withdrawn", "FSExists": "exists", "FSEditResult": "sha256"}[kind]
            self.assertEqual(result, answer[name])
        elif kind == "FSChange":
            self.assertIsNone(result)
        else:
            self.assertEqual(result, answer)

    def emptiest(self):
        """Calls with 0, ``False`` and what is empty, and the bodies that they
        send."""
        zero = {"idle_timeout_seconds": 0, "stop_after_seconds": 0}
        queue = {**zero, "queue_timeout_seconds": 0}
        create = {**queue, "budget_micros": 0, "nested": False, "labels": {}}
        for name, given, call in (
            ("create", create, lambda api, box, **o: api.create(wait=False, **o)),
            ("create", create, lambda api, box, **o: api.create_async(wait=False, **o)),
            ("fork", {**queue, "labels": {}}, lambda api, box, **o: box.fork(wait=False, **o)),
            ("start", {**queue, "discard_memory": False}, lambda api, box, **o: box.start(wait=False, **o)),
            ("resume", queue, lambda api, box, **o: box.resume(wait=False, **o)),
            ("update", zero, lambda api, box, **o: box.update(**o)),
            ("exec", {"env": {}, "stdin": "", "cwd": ""}, lambda api, box, **o: box.exec("true", wait=False, **o)),
            ("exec", {"stdin_timeout_seconds": 0}, lambda api, box, **o: box.exec("true", wait=False, stdin_open=True, **o)),
            ("exec", {"execution_timeout_seconds": 0}, lambda api, box, **o: box.exec("true", wait=False, **o)),
            ("cancel_job", {"force": False}, lambda api, box, **o: box.result("j").cancel(wait=False, **o)),
            ("preview", {"expires_in_seconds": 0}, lambda api, box, **o: box.preview(1, **o)),
            ("fs_mkdir", {"parents": False}, lambda api, box, **o: box.fs.mkdir("a", **o)),
            ("fs_edit", {"new_text": ""}, lambda api, box, **o: box.fs.edit("a", "b", **o)),
        ):
            server = self.server
            api = self.begin(lambda r: (200, {**answer_of("logs"), **answer_of("status"), "sha256": "0" * 64}))
            box = api.get("s")
            made = call(api, box, **given)
            if inspect.iscoroutine(made):
                asyncio.run(made)
            body = server.seen[-1].json
            self.assertEqual({k: v for k, v in body.items() if k in given}, given, name)
            if name not in ("cancel_job", "fs_mkdir", "fs_edit"):
                # None leaves an option out.
                made = call(api, box, **dict.fromkeys(given))
                if inspect.iscoroutine(made):
                    asyncio.run(made)
                self.assertFalse(set(server.seen[-1].json) & set(given), name)
            yield name, body

    def waits(self):
        """Calls that wait, and what they send so that Heaven holds its
        answer."""
        for name, path, call in (("run", "/v2/runs/r", lambda api, box, job: box.wait()),
                                 ("result", "/v2/sandboxes/s/jobs/j", lambda api, box, job: job.wait()),
                                 ("cancel_job", "/v2/sandboxes/s/jobs/j/cancel", lambda api, box, job: job.cancel())):
            def answer(r):
                running = {"state": "running", "exit_code": None} if len(self.server.seen) < 3 else {}
                return 200, answer_of("logs", job="j", **running) if "/jobs/" in r.path else answer_of("status", **(
                    {"sandbox": "s", "run": "r", "state": "queued" if len(self.server.seen) == 1 else "running"}))

            api = self.begin(answer)
            box = api.get("s")
            call(api, box, box.result("j"))
            asked = self.server.seen[2]
            self.assertEqual(asked.path, path)
            self.assertEqual(str((asked.query or asked.json)["wait_seconds"]), "20")
            yield name, asked.query or asked.json

    def test_every_refusal_keeps_its_code_and_all_that_heaven_said(self):
        case = next(c for c in CASES if c["operation"] == "create")
        for refused in FIXTURE["refusals"]:
            with self.subTest(refused["name"]):
                problem = {**refused["answer"]["error"], **FUTURE}
                error, asked = self.call(case, (refused["status"], {"error": problem}), max_retries=0)
                self.assertEqual((error.code, error.status, error.details), (problem["code"], refused["status"], problem))
                self.assertTrue(str(error).startswith(problem["message"]), str(error))
                self.assertEqual(error.retryable, refused["again"])
                self.assertEqual(error.idempotency_key, asked[0].key)
                # Heaven can have accepted a change that it answered with 503.
                self.assertEqual(error.outcome_unknown, problem.get("outcome_unknown", False) or refused["status"] == 503)
                self.assertEqual(refused["known"], problem["code"] in _contract.PROBLEM_CODES)
                for name in _contract.Problem.__optional_keys__ - {"idempotency_key", "outcome_unknown"}:
                    self.assertEqual(getattr(error, name), problem.get(name))

    def test_an_answer_without_what_the_sdk_reads_is_no_answer(self):
        for name, kind in _wire._ANSWERS.items():
            case = next(c for c in CASES if c["operation"] == name and c["name"] != "a command that has ended, so the offset is only repeated")
            status, good = self.reply(case)
            broken = [{}]
            for field in _wire._READS[kind].split():
                if not field.endswith("?"):
                    broken.append({k: v for k, v in good.items() if k != field})
                # A type that no field of these has.
                broken.append({**good, field.rstrip("?"): 1.5})
            if kind is _contract.Job:
                broken.append({**good, "encoding": "base64", "stdout": "not base64"})
            for answer in broken:
                with self.subTest(name, answer=answer):
                    error, asked = self.call(case, (status, answer), max_retries=0)
                    self.assertIsInstance(error, HeavenError)
                    self.assertEqual((error.code, error.outcome_unknown), ("no_answer", OPERATIONS[name]["idempotency"] != "read"))
            if kind is _contract.Job:
                # The SDK has always done without these.
                answer = {k: v for k, v in good.items() if k not in ("sandbox", "reason", "stdout_bytes", "stderr_bytes")}
                self.assertNotIsInstance(self.call(case, (status, answer))[0], Exception, name)
            # It is asked for again with the same key, and then all is well.
            result, asked = self.call(case, (status, {}), (status, good))
            self.assertNotIsInstance(result, Exception, name)
            self.assertEqual(len({r.key for r in asked}), 1, name)

    def test_an_edit_without_a_digest_is_no_answer(self):
        # An empty one could pass for no expectation in the next edit.
        case = next(c for c in CASES if c["operation"] == "fs_edit")
        for wrong in ({}, {"sha256": ""}, {"sha256": None}, {"sha256": 1}, {"sha256": "a" * 63}, {"sha256": "A" * 64}, {"sha256": "a" * 64 + "\n"}):
            error, asked = self.call(case, (200, {"sandbox": "s", **wrong}), max_retries=0)
            self.assertEqual((error.code, error.outcome_unknown), ("no_answer", True))

    def test_what_the_sdk_reads_is_what_the_contract_promises(self):
        whole = {"project_info", "templates", "feedback", "snapshot", "delete_snapshot", "download", "preview", "wallet", "storage"}
        self.assertEqual(set(_wire._ANSWERS) | whole, set(OPERATIONS))
        for name, kind in _wire._ANSWERS.items():
            self.assertEqual(kind.__name__, OPERATIONS[name]["answer"])
        for kind, fields in _wire._READS.items():
            self.assertLessEqual({field.rstrip("?") for field in fields.split()}, set(typing.get_type_hints(kind)), kind)
        self.assertEqual((_wire.PART, _contract.MAX_INPUT_BYTES),
                         tuple(OPERATIONS[name]["max_bytes"]["data"] for name in ("transfer", "input")))


if __name__ == "__main__":
    unittest.main()

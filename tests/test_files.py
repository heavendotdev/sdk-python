"""``box.fs``: what each operation sends, and what comes back."""
import base64
import gzip
import hashlib
import io
import os
import pathlib
import posixpath
import re
import tarfile
import tempfile
import threading
import unittest

from fake_heaven import DROP, HeavenTest, refusal, sandbox

from heaven import HeavenError, SandboxCopy, SandboxFile

MIB = 1024 * 1024
CHUNK = 512 * 1024


def entry(path, kind="file", size=1):
    return {"path": path, "kind": kind, "size": size}


def done(**more):
    return 200, {"sandbox": "s", **more}


class FilesTest(HeavenTest):
    def fs(self, *script, **options):
        self.server = self.serve(sandbox("running"), *script)
        return self.server.client(**options).sandboxes.get("s").fs

    def sent(self):
        requests = self.server.seen[1:]
        self.assertEqual({r.line for r in requests}, {"POST /v2/sandboxes/s/fs"})
        # A change has a key, and what only reads has none.
        for r in requests:
            self.assertEqual(r.key is None, r.json["op"] in ("list", "search", "stat", "exists"))
        return [r.json for r in requests]

    def test_each_operation_sends_its_own_fields_and_nothing_that_was_not_set(self):
        fs = self.fs(done(entry=entry("/work/a.md", size=5)), done(exists=False), *[done()] * 4, done(sha256="1" * 64), done(sha256="2" * 64))
        # A relative path starts in /work, and an answer has the absolute one.
        self.assertEqual(fs.stat("a.md"), SandboxFile("/work/a.md", "file", 5))
        self.assertIs(fs.exists("b"), False)
        for change in (lambda: fs.mkdir("docs"), lambda: fs.mkdir("a/b", parents=True), lambda: fs.remove("old"),
                       lambda: fs.rename("draft.md", "final.md")):
            self.assertIsNone(change())
        self.assertEqual(fs.edit("a.md", "one", "", expected_sha256=fs.edit("a.md", "one", "two")), "2" * 64)
        self.assertEqual(self.sent(), [
            {"op": "stat", "path": "a.md"},
            {"op": "exists", "path": "b"},
            {"op": "mkdir", "path": "docs", "parents": False},
            {"op": "mkdir", "path": "a/b", "parents": True},
            {"op": "remove", "path": "old"},
            {"op": "rename", "path": "draft.md", "to": "final.md"},
            {"op": "edit", "path": "a.md", "old_text": "one", "new_text": "two"},
            {"op": "edit", "path": "a.md", "old_text": "one", "new_text": "", "expected_sha256": "1" * 64},
        ])
        sent = len(self.server.seen)
        for wrong in (lambda: fs.edit("a.md", "", "x"), lambda: fs.search("src", ""), lambda: fs.stat("")):
            with self.assertRaises(ValueError):
                wrong()
        self.assertEqual(len(self.server.seen), sent)

    def test_a_list_and_a_search_read_every_page_and_iterate_only_what_is_used(self):
        # A page can be empty and still have a next, also the first one.
        pages = [done(entries=[], next="1"), done(entries=[entry("/work/src/a"), entry("/work/src/b", "directory", 4096)], next="2"),
                 done(entries=[], next="3"), done(entries=[entry("/work/src/c", "a kind from later")])]
        fs = self.fs(*pages, *pages)
        whole = [SandboxFile("/work/src/a", "file", 1), SandboxFile("/work/src/b", "directory", 4096),
                 SandboxFile("/work/src/c", "a kind from later", 1)]
        self.assertEqual(fs.list("src"), whole)
        self.assertEqual(fs.search("src", "*.py"), whole)
        first = {"op": "list", "path": "src", "limit": 200}
        found = {"op": "search", "path": "src", "query": "*.py", "limit": 200}
        self.assertEqual(self.sent(), [first, *({**first, "cursor": c} for c in "123"),
                                       found, *({**found, "cursor": c} for c in "123")])
        # A Heaven from before next_cursor sends only next. A newer one has both.
        for one in ({"next_cursor": "1"}, {"next_cursor": "1", "next": "1"}, {"next_cursor": None, "next": "1"}):
            got = self.fs(done(entries=[], **one), done(entries=[entry("/work/src/a")], next_cursor=None)).list("src")
            self.assertEqual((got, [r.get("cursor") for r in self.sent()]), (whole[:1], [None, "1"]))
        fs = self.fs(*pages)
        lazy = iter(fs.iterate("src"))
        self.assertEqual([next(lazy), next(lazy)], whole[:2])
        self.assertEqual(len(self.server.seen), 1 + 2)

    def test_a_change_whose_answer_was_lost_is_repeated_with_its_key_and_a_read_changed_nothing(self):
        lost = []

        def answer(r):
            if r.method == "GET":
                return sandbox("running")
            lost.append(r.json["op"])
            return DROP if r.json["op"] != "remove" or lost.count("remove") == 1 else done()

        self.server = self.serve(answer=answer)
        fs = self.server.client(max_retries=1).sandboxes.get("s").fs
        fs.remove("old", idempotency_key="mine")
        self.assertEqual([r.key for r in self.server.seen[1:]], ["mine"] * 2)
        with self.assertRaises(HeavenError) as raised:
            fs.exists("old")
        self.assertEqual((raised.exception.code, raised.exception.outcome_unknown, raised.exception.idempotency_key),
                         ("no_answer", False, None))
        with self.assertRaises(HeavenError) as raised:
            fs.edit("a.md", "one", "two", idempotency_key="mine")
        self.assertEqual((raised.exception.outcome_unknown, raised.exception.idempotency_key), (True, "mine"))

    def test_a_refusal_comes_back_as_it_is(self):
        for refused, unknown in ((refusal(409, "file_changed", field="expected_sha256"), False), (refusal(409, "outcome_unknown"), True)):
            fs = self.fs(refused)
            with self.assertRaises(HeavenError) as raised:
                fs.edit("a.md", "one", "two", expected_sha256="0" * 64)
            error = raised.exception
            self.assertEqual((error.code, error.retryable, error.outcome_unknown), (refused[1]["error"]["code"], False, unknown))
            # It is not sent again, and least of all with another key.
            self.assertEqual((len(self.sent()), error.idempotency_key), (1, self.server.seen[1].key))


def packed(name, content=None):
    """What a sandbox sends for a file, or for a folder without content."""
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w:gz", format=tarfile.PAX_FORMAT) as tar:
        entry = tarfile.TarInfo(name)
        entry.type, entry.size = (tarfile.DIRTYPE, 0) if content is None else (tarfile.REGTYPE, len(content))
        entry.mtime = 1.5
        tar.addfile(entry, io.BytesIO(content or b""))
        if content is None:
            entry = tarfile.TarInfo("inside")
            entry.size = 8 * MIB
            tar.addfile(entry, io.BytesIO(os.urandom(entry.size)))
    return out.getvalue()


REFUSED = refusal(409, "wrong_state", state="stopped")
GROWING = 200, {"run": "r", "size": 0, "offset": 0, "growing": True}


class Disk:
    """The files of a sandbox by their paths, as they are asked for. A folder
    is ``None`` and a link the text that it leads to. ``/work/link`` leads to
    ``/srv/real``, so ``..`` after it is ``/srv``."""

    def __init__(self, **files):
        self.files = {"/": None, "/work": None, "/srv": None, "/srv/real": None, **files}
        #: The requests whose answers get lost, once each or always.
        self.lose, self.always = set(), False
        self.stream = b""
        self.parts = {}
        self.asked = []
        #: What the commits get instead of an answer, in order.
        self.commits = []
        self.changed = []

    def answer(self, r):
        if r.path == "/v2/sandboxes/s":
            return sandbox("running")
        step = r.json["transfer"] if r.path.endswith("/transfer") else {}
        name = step.get("step") or (r.json["op"] if r.path.endswith("/fs") else r.method)
        self.asked.append(name)
        reply = self.act(r, step)
        if name == "commit" and self.commits:
            return self.commits.pop(0)
        if name in self.lose:
            self.lose -= set() if self.always else {name}
            return DROP
        return reply

    def act(self, r, step):
        path = os.path.join("/work", step.get("path") or (r.query or r.json)["path"])
        # The kernel follows the link before it takes the .., and a copy, which
        # only tidies the text, does not.
        path = posixpath.normpath(path if step else re.sub("^/work/link/", "/srv/real/", path))
        there = self.files.get(path)
        if r.path.endswith("/fs"):
            if path not in self.files:
                return refusal(404, "path_not_found", field="path")
            return done(entry=entry(path, "directory" if there is None else "symlink" if isinstance(there, str) else "file"))
        if r.method == "GET":
            return (200, there) if isinstance(there, bytes) and len(there) <= MIB else refusal(409, "file_refused", message="Not in one answer.")
        if not step:
            self.files[path] = r.body
            return 200, {"bytes": len(r.body)}
        offset, data = step.get("offset", 0), b""
        if step["direction"] == "pack":
            if path not in self.files:
                return 409, {"error": {"code": "file_refused", "message": "This path does not exist in the sandbox."}}
            self.stream = self.stream or packed(".", there)
            data = self.stream[offset:offset + CHUNK]
        elif step["step"] == "chunk":
            self.parts[offset] = base64.b64decode(r.json["data"])
        elif step["step"] == "commit":
            self.stream = b"".join(part for _, part in sorted(self.parts.items()))
        if step["step"] == "commit":
            if step["digest"] != hashlib.sha256(self.stream).hexdigest():
                return refusal(409, "file_refused")
            if step["direction"] == "unpack":
                with tarfile.open(fileobj=io.BytesIO(self.stream)) as tar:
                    (self.only,) = tar.getmembers()
                    self.files[path] = tar.extractfile(self.only).read()
        end = offset + len(data)
        return 200, {"run": "r", "size": len(self.stream), "offset": end, "data": base64.b64encode(data).decode(),
                     "growing": step["step"] == "chunk" and end < len(self.stream), "files": 1, "changed": self.changed}


class ContentTest(HeavenTest):
    """``read``, ``write`` and the copies."""

    def disk(self, options=None, **files):
        disk = Disk(**files)
        self.server = self.serve(answer=disk.answer)
        return disk, self.server.client(**options or {}).sandboxes.get("s").fs

    def fails(self, call, **expected):
        with self.assertRaises(HeavenError) as raised:
            call()
        self.assertEqual({name: getattr(raised.exception, name) for name in expected}, expected)
        return raised.exception

    def test_up_to_1_mib_goes_in_one_request_and_more_as_a_copy(self):
        disk, fs = self.disk()
        self.assertIsNone(fs.write("a.txt", "\u00e9\n", idempotency_key="mine"))
        self.assertEqual((fs.read("a.txt"), self.server.seen[1].key), (b"\xc3\xa9\n", "mine"))
        for data in (b"", bytearray(b"\0\xff"), b"x" * MIB):
            fs.write("/etc/a", data)
            self.assertEqual(fs.read("/etc/a"), data)
        self.assertEqual(set(disk.asked), {"GET", "POST"})
        self.assertEqual(len(disk.asked), 8)
        # Text counts in bytes, and what does not compress takes many chunks.
        for path, at, data in (("/work/b", "/work/b", "\u00e9" * (MIB // 2) + "x"), ("c", "/work/c", os.urandom(6 * CHUNK + 1)),
                               ("link/../d", "/srv/d", b"x" * (MIB + 1)), ("link/e", "/srv/real/e", b"x" * (MIB + 1))):
            for lost in (set(), {"start", "chunk", "commit"}):
                with self.subTest(path, lost=lost):
                    disk, fs = self.disk()
                    disk.lose = {*lost}
                    fs.write(path, data)
                    raw = data.encode() if isinstance(data, str) else data
                    self.assertEqual(disk.files[at], raw)
                    # Like a small write, only for the owner, and where the path leads.
                    self.assertEqual((disk.only.name, disk.only.mode, {r.json["transfer"]["path"] for r in self.server.seen if r.path.endswith("/transfer")}),
                                     (".", 0o600, {at}))
                    self.assertNotIn("POST", disk.asked)
                    fs.write(path, raw)  # It also replaces a file.
                    disk.stream, disk.lose = b"", {*lost}
                    self.assertEqual(fs.read(path), raw)
                    self.assertEqual((disk.asked[-1], "abort" in disk.asked), ("commit", False))

    def test_a_large_write_is_refused_where_a_copy_would_do_something_else(self):
        big = b"x" * (MIB + 1)
        for path, code, says in (("to", "file_refused", "leads to"), ("/work/folder", "file_refused", "directory and not a file"),
                                 (".", "file_refused", "directory"), ("link/..", "file_refused", "directory"),
                                 ("/new/a", "path_not_found", "mkdir")):
            disk, fs = self.disk(**{"/work/to": "/etc/passwd", "/work/folder": None})
            before = {**disk.files}
            error = self.fails(lambda: fs.write(path, big), code=code, outcome_unknown=False)
            self.assertIn(says, error.message)
            self.assertEqual((disk.files, {*disk.asked}), (before, {"stat"}))
        disk, fs = self.disk()
        for key in ("mine", ""):
            error = self.fails(lambda: fs.write("a", big, idempotency_key=key), code="invalid_request", field="idempotency_key",
                               limit=MIB, idempotency_key=None, outcome_unknown=False)
            self.assertIn("Nothing was sent", error.message)
        for path in ("folder/", "new/", ""):
            for data in (b"x", big):
                with self.assertRaises(ValueError, msg=path):
                    fs.write(path, data)
        for data in (3, None, ["a"], "\ud800"):
            with self.assertRaises(ValueError, msg=data):
                fs.write("a", data)
        self.assertEqual(disk.asked, [])

    def test_a_write_that_failed_never_goes_another_way_and_says_what_is_known(self):
        disk, fs = self.disk({"max_retries": 1})
        disk.lose, disk.always = {"POST"}, True
        self.fails(lambda: fs.write("a", "x", idempotency_key="mine"), code="no_answer", outcome_unknown=True, idempotency_key="mine")
        self.assertEqual(({*disk.asked}, {r.key for r in self.server.seen[1:]}), ({"POST"}, {"mine"}))
        server = self.serve(sandbox("running"), refusal(409, "file_refused"))
        self.fails(lambda: server.client().sandboxes.get("s").fs.write("a", "x"), code="file_refused", outcome_unknown=False)
        self.assertEqual(server.lines[1:], ["POST /v2/sandboxes/s/files?path=a"])
        # Only the commit of a large one changes the file.
        for what, lose, commits, code in (("lost chunks", {"chunk"}, [], "no_answer"), ("lost commits", {"commit"}, [], "outcome_unknown"),
                                          ("refused", set(), [REFUSED], "wrong_state"), ("lost, then refused", set(), [DROP, REFUSED], "outcome_unknown"),
                                          ("still at it, then refused", set(), [GROWING, REFUSED], "outcome_unknown")):
            with self.subTest(what):
                disk, fs = self.disk({"max_retries": 1}, **{"/work/a": b"old"})
                disk.lose, disk.always, disk.commits = lose, True, commits
                error = self.fails(lambda: fs.write("/work/a", b"x" * (MIB + 1)), code=code, outcome_unknown=code == "outcome_unknown",
                                   idempotency_key=None)
                self.assertNotIn("idempotency key", error.message)
                self.assertEqual("Look at the path before" in error.message, error.outcome_unknown)
                self.assertEqual((disk.asked.count("start"), disk.asked[-1], "POST" in disk.asked), (1, "abort", False))

    def test_a_copy_that_was_being_put_in_place_and_then_refused_may_be_there(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        local = pathlib.Path(folder.name, "in")
        local.write_bytes(b"new")
        for commits, unknown in (([REFUSED], False), ([DROP, REFUSED], True), ([GROWING, REFUSED], True), ([GROWING, GROWING, DROP, REFUSED], True)):
            for call in (lambda box: box.fs.copy_from_local(local, "a"), lambda box: box.upload(local, "a")):
                disk, _ = self.disk()
                disk.commits = [*commits]
                box = self.server.client(max_retries=1).sandboxes.get("s")
                # The code is still why the last try was refused.
                error = self.fails(lambda: call(box), code="wrong_state", status=409, state="stopped", outcome_unknown=unknown)
                self.assertEqual(error.message.count("look at them before you try again"), unknown)
                self.assertEqual((str(error), disk.asked[-1]), (error.message, "abort"))
        # A copy out of the sandbox changes nothing there.
        disk, fs = self.disk(**{"/work/a": b"x"})
        disk.commits = [GROWING, REFUSED]
        self.fails(lambda: fs.copy_to_local("a", local.with_name("out")), code="wrong_state", outcome_unknown=False)

    def test_a_read_that_fails_gives_nothing_and_changes_nothing(self):
        disk, fs = self.disk(**{"/work/folder": None})
        self.assertIn("is a folder", self.fails(lambda: fs.read("folder"), code="file_refused").message)
        self.fails(lambda: fs.read("missing"), code="path_not_found")
        self.assertEqual(disk.asked, ["GET", "stat"] * 2)
        # Only a link has to be opened to know.
        disk, fs = self.disk(**{"/work/to": "folder"})
        disk.stream = packed(".")
        self.assertIn("leads to a folder", self.fails(lambda: fs.read("to"), code="file_refused").message)
        # What is in it was not read: 8 MiB would be 16 chunks. One that was on
        # its way can arrive after the abort.
        self.assertLessEqual(disk.asked.count("chunk"), 5)
        self.assertEqual([name for name in disk.asked if name != "chunk"], ["GET", "stat", "start", "abort"])
        server = self.serve(sandbox("running"), refusal(409, "wrong_state", state="stopped"))
        self.fails(lambda: server.client().sandboxes.get("s").fs.read("a"), code="wrong_state")
        self.assertEqual(len(server.seen), 2)
        good = packed(".", b"x" * (MIB + 1))
        for what, stream in (("half of it", good[:len(good) // 2]), ("another name", packed("other", b"x")), ("no stream", b"x"),
                             ("no file", gzip.compress(b"\0" * 10240)), ("nothing", gzip.compress(b""))):
            with self.subTest(what):
                disk, fs = self.disk(**{"/work/a": b"x" * (MIB + 1)})
                disk.stream = stream
                self.fails(lambda: fs.read("/work/a"), code="file_refused", outcome_unknown=False, idempotency_key=None)
        disk, fs = self.disk({"max_retries": 1}, **{"/work/a": b"x" * (MIB + 1)})
        disk.lose, disk.always = {"commit"}, True
        self.fails(lambda: fs.read("/work/a"), code="no_answer", outcome_unknown=False, idempotency_key=None)

    def test_an_abort_does_not_wait_for_the_chunks_that_are_on_their_way(self):
        disk, fs = self.disk(**{"/work/to": "folder"})
        disk.stream = packed(".")
        sent, aborted, late = threading.Semaphore(0), threading.Event(), threading.Semaphore(0)

        def answer(r):
            step = r.json["transfer"] if r.path.endswith("/transfer") else {}
            if step.get("step") == "chunk" and step.get("offset"):
                # The network holds these three until the abort has overtaken them.
                sent.release()
                aborted.wait(10)
                disk.answer(r)
                late.release()
                return refusal(409, "file_refused", message="There is no such copy.")
            if step.get("step") == "chunk":
                for _ in range(3):
                    sent.acquire(timeout=10)
            reply = disk.answer(r)
            if step.get("step") == "abort":
                aborted.set()
            return reply

        self.server.answer = answer
        # The error is why the copy ended, and not what the late chunks got.
        self.assertIn("leads to a folder", self.fails(lambda: fs.read("to"), code="file_refused", outcome_unknown=False).message)
        for _ in range(3):
            self.assertTrue(late.acquire(timeout=10))
        self.assertEqual(disk.asked, ["GET", "stat", "start", "chunk", "abort", "chunk", "chunk", "chunk"])

    def test_a_file_that_says_a_wrong_size_is_refused_and_not_cut_off(self):
        # One in /proc says that it is empty, so a copy has only its start.
        for size, changed, whole in ((0, True, False), (1, True, False), (MIB, True, False), (1, False, True), (MIB + 1, True, True)):
            with self.subTest(size=size, changed=changed):
                disk, fs = self.disk(**{"/work/a": b"x" * (MIB + 1)})
                disk.stream, disk.changed = packed(".", b"x" * size), ["."] if changed else []
                if whole:
                    self.assertEqual(fs.read("a"), b"x" * size)
                else:
                    # The refusal is the one of the file itself.
                    error = self.fails(lambda: fs.read("a"), code="file_refused", status=409, outcome_unknown=False)
                    self.assertEqual(error.message, "Not in one answer.")
                self.assertEqual(disk.asked[-1], "commit")

    def test_files_are_copied_from_and_to_this_computer_like_upload_and_download(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        top = pathlib.Path(folder.name)
        (top / "in").write_bytes(b"data")
        (top / "folder").mkdir()
        disk, fs = self.disk()
        self.assertEqual(fs.copy_from_local(top / "in", "/work/a"), SandboxCopy(1, [], []))
        self.assertEqual(disk.files["/work/a"], b"data")
        self.assertEqual(fs.copy_to_local("/work/a", top / "out"), SandboxCopy(1, [], []))
        self.assertEqual((top / "out").read_bytes(), b"data")
        # A file never takes the place of a folder.
        self.fails(lambda: fs.copy_to_local("/work/a", top / "folder"), code="file_refused")
        # The sandbox had done its part by then, so it was told nothing more.
        self.assertEqual(disk.asked[-1], "commit")
        self.assertEqual({path.name for path in top.iterdir()}, {"in", "out", "folder"})


if __name__ == "__main__":
    unittest.main()

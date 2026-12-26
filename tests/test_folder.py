"""What a copy writes on this computer, whatever the sandbox sends."""
import base64
import gzip
import hashlib
import io
import json
import os
import pathlib
import stat
import tarfile
import tempfile
import threading
import unittest

from fake_heaven import DROP, HeavenTest, refusal, sandbox

from heaven import HeavenError, SandboxCopy

CHUNK = 512 * 1024
FOLDER, FILE, LINK = tarfile.DIRTYPE, tarfile.REGTYPE, tarfile.SYMTYPE
TOP = (FOLDER, ".", "")


def stream(items):
    """A stream as a sandbox could make it, honest or not."""
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w:gz", format=tarfile.PAX_FORMAT) as tar:
        for kind, name, content in items:
            entry = tarfile.TarInfo(name)
            entry.type, entry.mode, entry.mtime = kind, 0o755 if kind == FOLDER else 0o644, 1
            if kind == LINK or kind == tarfile.LNKTYPE:
                entry.linkname = content
            elif kind == FILE:
                entry.size = len(content)
            tar.addfile(entry, io.BytesIO(content.encode()) if kind == FILE else None)
    return out.getvalue()


def tree(folder):
    """Everything below a folder: links by where they lead, files by mode and content."""
    out = {}
    for path in sorted(pathlib.Path(folder).rglob("*")):
        mode = path.lstat().st_mode
        out[str(path.relative_to(folder))] = (os.readlink(path) if stat.S_ISLNK(mode) else
                                              (oct(stat.S_IMODE(mode)), path.read_bytes() if stat.S_ISREG(mode) else "/"))
    return out


@unittest.skipIf(os.name == "nt", "it needs links and permissions")
class FolderTest(HeavenTest):
    def holding(self, content, files):
        """A sandbox that holds one stream. Every second answer is lost, after
        the sandbox acted on it."""
        received, calls = {}, iter(range(10**6))

        def answer(r):
            nonlocal content
            if r.method == "GET":
                return sandbox("running")
            step = r.json["transfer"]
            upload, offset, data = step["direction"] == "unpack", step.get("offset", 0), b""
            if upload and step["step"] == "chunk":
                received[offset] = base64.b64decode(r.json["data"])
            if upload and step["step"] == "commit":
                content = b"".join(part for _, part in sorted(received.items()))
            if next(calls) % 2 == 0:
                return DROP
            if step["step"] == "commit" and step["digest"] != hashlib.sha256(content).hexdigest():
                return refusal(409, "file_refused")
            if not upload and step["step"] == "chunk":
                data = content[offset:offset + CHUNK]
            end = offset + len(data)
            return 200, {"run": "r", "size": len(content), "offset": end, "data": base64.b64encode(data).decode(),
                         "growing": step["step"] == "chunk" and end < len(content), "files": files}

        return self.serve(answer=answer).client(max_retries=9).sandboxes.get("s")

    def scratch(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        return pathlib.Path(folder.name)

    def test_a_folder_comes_back_as_it_was_also_when_answers_are_lost(self):
        top = self.scratch()
        source, target, long = top / "source", top / "target", "n" * 120
        (source / long).mkdir(parents=True)
        (source / long / "é").write_text("deep")
        (source / long / "é").chmod(0o755)
        (source / "zero").touch()
        os.utime(source / "zero", (-5.5, -5.5))
        (source / "big").write_bytes(b"".join(hashlib.sha256(b"%d" % i).digest() for i in range(60_000)))
        (source / "link").symlink_to("/etc/passwd")
        (source / "empty").mkdir(0o500)
        box = self.holding(b"", 4)
        self.assertEqual(box.upload(source, "app"), SandboxCopy(4, [], []))
        target.mkdir()
        (target / "mine").write_text("stays")
        self.assertEqual(box.download("app", target), SandboxCopy(4, [], []))
        self.assertEqual((target / "zero").stat().st_mtime, -5.5)
        self.assertEqual((target / "mine").read_text(), "stays")
        (target / "mine").unlink()
        self.assertEqual(tree(target), tree(source))
        self.assertEqual({path.name for path in top.iterdir()}, {"source", "target"})

    def test_names_that_meet_on_this_disk_leave_the_first_and_name_the_others(self):
        """The cases of contract.json that all SDKs share. The disk under the
        test says which result is right."""
        cases = json.loads((pathlib.Path(__file__).parent / "contract.json").read_text(encoding="utf-8"))["folders"]
        self.assertTrue(cases)
        for case in cases:
            with self.subTest(case["name"]):
                probe, target = self.scratch(), self.scratch()
                (probe / case["alike"][0]).touch()
                want = case["together" if os.path.lexists(probe / case["alike"][1]) else "apart"]
                for name, content in case["here"]:
                    (target / name).write_text(content)
                items = [TOP] + [(FOLDER, name, "") if content == "/" else (LINK, name, content[3:]) if content.startswith("-> ") else
                                 (FILE, name, content) for name, content in case["sent"]]
                copied = self.holding(stream(items), sum(kind != FOLDER for kind, _, _ in items)).download("app", target)
                self.assertEqual(copied, SandboxCopy(want["files"], want["skipped"], []))
                for name, content in want["holds"].items():
                    path = target / name
                    self.assertEqual("-> " + os.readlink(path) if path.is_symlink() else "/" if path.is_dir() else path.read_text(), content, name)
                self.assertEqual(len(tree(target)), len(want["holds"]), tree(target))

    def test_nothing_is_written_outside_the_target_whatever_the_stream_and_the_links_in_it_say(self):
        for what, *items in (
            ("a way up", TOP, (FILE, "../evil", "x")),
            ("a way up from below", TOP, (FOLDER, "a", ""), (FILE, "a/../../evil", "x")),
            ("a name of its own", TOP, (FILE, "/tmp/evil", "x")),
            ("a file through a link of the stream", TOP, (LINK, "a", "../outside"), (FILE, "a/evil", "x")),
            ("a name that turns into a link", TOP, (FOLDER, "a", ""), (LINK, "a", "../outside"), (FILE, "a/evil", "x")),
            ("a link as the target itself", (LINK, ".", "outside")),
            ("a hard link", TOP, (tarfile.LNKTYPE, "a", "../outside/kept")),
            ("a link where a folder has files", TOP, (FILE, "new", "x"), (LINK, "full", "../outside")),
            ("fewer files than were promised", TOP, (FILE, "new", "x"), (FOLDER, "b", "")),
        ):
            with self.subTest(what):
                top = self.scratch()
                (top / "outside").mkdir()
                (top / "target" / "full").mkdir(parents=True)
                (top / "target" / "full" / "mine").write_text("x")
                before = tree(top)
                files = sum(kind != FOLDER for kind, _, _ in items) + what.startswith("fewer")
                with self.assertRaises(HeavenError) as raised:
                    self.holding(stream(items), files).download("app", top / "target")
                self.assertEqual(raised.exception.code, "file_refused")
                self.assertEqual(tree(top), before)

        # Links that are in the target already are replaced, not followed.
        top = self.scratch()
        (top / "outside").mkdir()
        (top / "outside" / "kept").write_text("x")
        before, target = tree(top / "outside"), top / "target"
        target.mkdir()
        (target / "a").symlink_to("../outside")
        (target / "b").symlink_to("../outside/kept")
        items = [TOP, (FOLDER, "a", ""), (FILE, "a/kept", "new"), (FILE, "b", "new"), (LINK, "c", "../outside/kept")]
        self.holding(stream(items), 3).download("app", target)
        self.assertEqual(tree(top / "outside"), before)
        self.assertEqual(tree(target), {"a": ("0o755", "/"), "a/kept": ("0o644", b"new"), "b": ("0o644", b"new"), "c": "../outside/kept"})

    def test_a_copy_that_fails_ends_its_other_steps_and_forgets_itself(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        big = pathlib.Path(folder.name, "big")
        big.write_bytes(os.urandom(6 * 512 * 1024))
        refused = threading.Event()

        def answer(r):
            if r.method == "GET":
                return sandbox("running")
            step = r.json["transfer"]
            if step["step"] == "chunk" and step["offset"] == 0:
                refused.set()
                return refusal(409, "file_refused")
            if step["step"] == "chunk":
                refused.wait(10)
                return DROP  # and asked for again, for as long as the copy goes on
            return 200, {"run": "r", "files": 1}

        server = self.serve(answer=answer)
        with self.assertRaises(HeavenError) as raised:
            server.client().sandboxes.get("s").upload(big, "big")
        self.assertEqual(raised.exception.code, "file_refused")
        steps = [r.json["transfer"]["step"] for r in server.seen if r.method == "POST"]
        # What was on its way can still arrive, and nothing goes out again.
        self.assertLessEqual(len(steps[steps.index("abort"):]), 4)


if __name__ == "__main__":
    unittest.main()

"""A folder as a sandbox sends it. go-folder.go writes go-folder.tar.gz the
way the sandbox packs a folder, with Go's archive/tar. Go writes a header
without PAX records when it can: then an ASCII name longer than 100 bytes,
of an entry whose time is whole seconds, is split between the USTAR prefix
and name fields. Other long, non-ASCII or sub-second entries get PAX
records."""
import base64
import gzip
import hashlib
import io
import os
import pathlib
import stat
import tarfile
import tempfile
import unittest

from fake_heaven import HeavenTest, refusal, sandbox

from heaven import HeavenError, SandboxCopy

A = "a" * 60 + "/" + "b" * 60
C = "c" * 60 + "/" + "d" * 60
G = "g" * 100 + "/" + "h" * 100
J = "j" * 90
# The tree that was packed: links by where they lead, files by mode and content.
PACKED = {
    A[:60]: "755/",
    A: "755/",
    f"{A}/{'e' * 99}": "644 long name part",  # prefix 121 bytes, name 99
    f"{A}/link": "-> same.txt",  # a link split for USTAR
    f"{A}/same.txt": "644 under a",
    C[:60]: "755/",
    C: "755/",
    f"{C}/same.txt": "755 under c",  # the same name under another long path
    "f" * 100: "644 exactly 100",  # the whole name field, without a prefix
    G[:100]: "755/",
    G: "755/",  # prefix and name 100 bytes each
    f"{G}/{'i' * 60}": "644 pax long",  # too long to split: PAX
    J: "755/",
    f"{J}/éééééé.txt": "644 pax unicode",  # not ASCII: PAX
    "longlink": "-> ../" + "k" * 120,
    "short.txt": "644 short",
    "sub": "755/",
    "sub/precise.txt": "600 precise",  # sub-second time: PAX
}
FILES = 10
WHOLE = 1_700_000_000
FIXTURE = pathlib.Path(__file__).with_name("go-folder.tar.gz")


def tree(folder):
    out = {}
    for path in sorted(pathlib.Path(folder).rglob("*")):
        mode = path.lstat().st_mode
        out[path.relative_to(folder).as_posix()] = (
            "-> " + os.readlink(path) if stat.S_ISLNK(mode) else
            oct(stat.S_IMODE(mode))[2:] + (" " + path.read_text() if stat.S_ISREG(mode) else "/"))
    return out


@unittest.skipIf(os.name == "nt", "it needs links and permissions")
class GoFolderTest(HeavenTest):
    def holding(self, content, files=FILES):
        """A sandbox that sends ``content``, which holds ``files`` files and
        links, and keeps what is sent to it."""
        received = {}
        held = [content]

        def answer(r):
            if r.method == "GET":
                return sandbox("running")
            step = r.json["transfer"]
            upload, offset, data = step["direction"] == "unpack", step.get("offset", 0), b""
            if upload and step["step"] == "chunk":
                received[offset] = base64.b64decode(r.json["data"])
            if upload and step["step"] == "commit":
                held[0] = b"".join(part for _, part in sorted(received.items()))
            if step["step"] == "commit" and step["digest"] != hashlib.sha256(held[0]).hexdigest():
                return refusal(409, "file_refused")
            if not upload and step["step"] == "chunk":
                data = held[0][offset:offset + 512 * 1024]
            end = offset + len(data)
            return 200, {"run": "r", "size": len(held[0]), "offset": end, "data": base64.b64encode(data).decode(),
                         "growing": step["step"] == "chunk" and end < len(held[0]), "files": files}

        return self.serve(answer=answer).client().sandboxes.get("s"), held

    def scratch(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        return pathlib.Path(folder.name)

    def test_a_folder_from_the_sandboxs_go_code_keeps_every_name_also_those_split_for_ustar(self):
        top = self.scratch()
        box, _ = self.holding(FIXTURE.read_bytes())
        self.assertEqual(box.download("app", str(top / "first")), SandboxCopy(FILES, [], []))
        self.assertEqual(tree(top / "first"), PACKED)
        for name in (A, f"{A}/same.txt", f"{C}/same.txt", f"{G}/{'i' * 60}", "short.txt"):
            self.assertEqual((top / "first" / name).stat().st_mtime, WHOLE, name)
        self.assertAlmostEqual((top / "first" / "sub/precise.txt").stat().st_mtime, WHOLE + 0.123456, places=5)

        # And back: what this SDK sends unpacks to the same tree.
        back, sent = self.holding(b"")
        self.assertEqual(back.upload(str(top / "first"), "app"), SandboxCopy(FILES, [], []))
        again, _ = self.holding(sent[0])
        self.assertEqual(again.download("app", str(top / "again")), SandboxCopy(FILES, [], []))
        self.assertEqual(tree(top / "again"), PACKED)

    def test_a_prefix_leads_nowhere_outside(self):
        for what, name in (("a way up", "../" + "x" * 100), ("a way up from below", "deep/../../" + "x" * 100),
                           ("a name of its own", "/tmp/" + "x" * 100)):
            with self.subTest(what):
                out = io.BytesIO()
                with tarfile.open(fileobj=out, mode="w", format=tarfile.USTAR_FORMAT) as tar:
                    for entry_name, kind in ((".", tarfile.DIRTYPE), ("deep", tarfile.DIRTYPE), (name, tarfile.REGTYPE)):
                        entry = tarfile.TarInfo(entry_name)
                        entry.type, entry.mtime, entry.size = kind, WHOLE, 1 if kind == tarfile.REGTYPE else 0
                        tar.addfile(entry, io.BytesIO(b"x") if kind == tarfile.REGTYPE else None)
                raw = out.getvalue()
                self.assertNotEqual(raw[1024 + 345:1024 + 346], b"\0", "the name was not split")
                top = self.scratch()
                (top / "outside").mkdir()
                box, _ = self.holding(gzip.compress(raw), 1)
                with self.assertRaises(HeavenError) as raised:
                    box.download("app", str(top / "target"))
                self.assertEqual(raised.exception.code, "file_refused")
                self.assertEqual(sorted(p.name for p in top.rglob("*")), ["outside"])


if __name__ == "__main__":
    unittest.main()

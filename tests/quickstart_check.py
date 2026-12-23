"""Run the examples against a stand-in, as programs that installed the SDK
would. script/check.sh runs it with the installed package, first without the
async extra."""
import asyncio
import contextlib
import io
import os
import pathlib
import sys
import tempfile
from unittest import mock

import quickstart
import reconnect
from fake_heaven import FakeHeaven, job, refusal, sandbox


def answer(r):
    if r.method == "DELETE":
        return sandbox("deleted")
    if r.path == "/v2/sandboxes":
        return sandbox("running")
    if r.json == {"command": "uname -s", "wait_seconds": 1}:
        return job("finished", stdout="Linux\n")
    if r.json == {"command": "'pwd'", "wait_seconds": 1}:
        return job("finished", stdout="/work\n")
    return refusal(404, "not_found")


with FakeHeaven(answer=answer) as server, contextlib.redirect_stdout(io.StringIO()) as out:
    quickstart.main(server.client())
if out.getvalue() != "Linux\n" or not server.lines[-1].startswith("DELETE /v2/sandboxes/s"):
    raise SystemExit(f"the quickstart printed {out.getvalue()!r} and sent {server.lines}")


class Ended(BaseException):
    """The program is ended in the middle."""


class Output(io.TextIOWrapper):
    def __init__(self, ends):
        super().__init__(io.BytesIO(), write_through=True)
        self.ends = ends

    @property
    def buffer(self):
        return self

    def write(self, data):
        if isinstance(data, str):
            return super().write(data)
        if self.ends and data == b"3":
            raise Ended
        super().write(data.decode())
        return len(data)


def follow(r):
    paths = {"/v2/sandboxes": sandbox("queued"), "/v2/runs/r": sandbox("running"), "/v2/sandboxes/s/exec": job("running"),
             "/v2/sandboxes/s/jobs/j": job("finished"), "/v2/sandboxes/s": sandbox("deleted" if r.method == "DELETE" else "running")}
    at = int(r.query.get("after", 0))
    more = job("running" if at < 5 else "finished", stdout=str(at + 1) if at < 5 else "", next=str(min(at + 1, 5)), stdout_bytes=5)
    return more if r.path.endswith("/logs") else paths.get(r.path, refusal(404, "not_found"))


def before_the_job(saved, state):
    """The program is ended after Heaven took the command, and before it is
    saved."""
    if "job" in state:
        raise Ended
    save(saved, state)


printed, save = "", reconnect.save
with FakeHeaven(answer=follow) as server, tempfile.TemporaryDirectory() as folder:
    for saves, ends in ((before_the_job, False), (save, True), (save, False)):
        with contextlib.redirect_stdout(Output(ends)) as out, contextlib.suppress(Ended):
            with mock.patch.object(reconnect, "save", saves):
                reconnect.main(server.client(), pathlib.Path(folder, "saved.json"))
        printed += super(Output, out).buffer.getvalue().decode()
    left = os.listdir(folder)
changes = [r for r in server.seen if r.method != "GET"]
sent = [f"{r.method} {r.path}" for r in changes]
# Both are sent again, with the same keys, so neither is made twice.
begun = ["POST /v2/sandboxes", "POST /v2/sandboxes/s/exec"]
if printed != "12345It ended with 0\n" or left or sent != begun * 2 + ["DELETE /v2/sandboxes/s"] or changes[0].key != changes[2].key \
        or changes[1].key != changes[3].key or changes[0].json != {"stop_after_seconds": 3600}:
    raise SystemExit(f"the reconnect example printed {printed!r}, left {left} and sent {sent}")

if os.environ.get("HEAVEN_SDK_ASYNC") == "1":
    import async_quickstart

    from heaven import AsyncHeaven

    with FakeHeaven(answer=answer) as server, contextlib.redirect_stdout(io.StringIO()) as out:
        asyncio.run(async_quickstart.main(AsyncHeaven("project-key", base_url="http://127.0.0.1:%d" % server.port)))
    if out.getvalue() != "Linux\n/work\n" or "DELETE /v2/sandboxes/s" not in server.lines:
        raise SystemExit(f"the async quickstart printed {out.getvalue()!r} and sent {server.lines}")
print("The examples ran and left nothing running.", file=sys.stderr)

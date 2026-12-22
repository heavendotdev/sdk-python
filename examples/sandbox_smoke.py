"""Exercise one disposable sandbox on a named test deployment."""

import os
import pathlib
import tempfile
from uuid import uuid4

from heaven import Heaven, HeavenError, SandboxCopy


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def smoke(client):
    api = client.sandboxes
    account = api.project()
    check(account["selected"] == account["project"]["id"], "wrong project selected")
    key = "smoke-" + uuid4().hex
    memory = os.getenv("HEAVEN_TEST_MEMORY_SIZE")
    options = dict(size=memory, name=key, idempotency_key=key, stop_after_seconds=60, labels={"test": "smoke"}, wait=False)
    accepted = api.create(**options)
    try:
        repeated = api.create(**options)
        check(repeated.id == accepted.id and repeated.run == accepted.run, "create retry changed the target")
        accepted.wait()
        box = api.get_run(accepted.run)
        check(box.state == "running" and box.id == accepted.id, "the run did not reach running")
        check(api.get(box.name).id == box.id, "the name led to another sandbox")
        listed = api.list(state="running", labels={"test": "smoke"})
        check(any(entry.id == box.id for entry in listed), "missing sandbox in project")
        payload = b"heaven\0\xff"
        path = "/var/tmp/heaven-sdk-smoke"
        check(box.write_file(path, payload) == len(payload), "short upload")
        check(box.read_file(path) == payload, "file differed after download")
        job = box.exec("printf smoke", wait=False)
        result = box.result(job.id).wait()
        check(result.exit_code == 0 and result.stdout == "smoke", "command failed")
        check(box.logs(job.id, result.next).stdout == "", "logs repeated what was read")
        # Files survive a stop on every size.
        check(box.stop().state == "stopped", "stop did not keep files")
        check(box.stop().state == "stopped", "a second stop failed")
        check(box.start(stop_after_seconds=60).state == "running", "start did not reach running")
        check(box.read_file(path) == payload, "file differed after stop and start")
        # The rest needs a real virtual machine.
        if memory:
            timed = box.update(idle_timeout_seconds=600, stop_after_seconds=3600).status
            check(timed["idle_timeout_seconds"] == 600 and timed["stop_at"], "update did not set the times")
            timed = box.update(stop_after_seconds=0).status
            check(timed["idle_timeout_seconds"] == 600 and not timed["stop_at"], "update changed the wrong time")
            # A folder goes in, a command reads it and answers live, and the folder comes out.
            with tempfile.TemporaryDirectory() as folder:
                local = pathlib.Path(folder)
                (local / "in.txt").write_text("in\n")
                check(box.upload(local, "smoke") == SandboxCopy(1, [], []), "the folder did not arrive")
                live = []
                made = box.exec('cat in.txt - > out.txt; printf %s "$WHO"; echo problem >&2; exit 3',
                                cwd="/work/smoke", env={"WHO": "smoke"}, stdin=b"\xff\n", on_stdout=live.append)
                check((made.exit_code, made.stdout, made.stderr, "".join(live)) == (3, "smoke", "problem\n", "smoke"),
                      "the command got something else than it was given")
                check(box.download("smoke", local / "back").files == 2, "the folder did not come back")
                check((local / "back" / "out.txt").read_bytes() == b"in\n\xff\n", "a file came back changed")
            check(box.exec("sleep 600", wait=False).cancel(force=True).state == "cancelled", "cancel left the command")
            check(box.pause().state == "paused", "pause did not keep memory")
            try:
                box.start()
                check(False, "a start lost the saved memory without being told to")
            except HeavenError as error:
                check(error.code == "memory_saved", "a start failed in another way")
            check(box.resume(stop_after_seconds=60).state == "running", "resume did not reach running")
        check("available_micros" in api.wallet(), "missing balance")
    finally:
        check(accepted.delete().state == "deleted", "delete left the sandbox")


if __name__ == "__main__":
    smoke(Heaven(base_url=os.environ["HEAVEN_TEST_ORIGIN"], api_key=os.environ["HEAVEN_API_KEY"]))
    print("Sandbox smoke passed and the test sandbox was deleted.")

"""Follow a long command. End this program whenever you like and run it again:
it goes on after the output that you have seen, and starts nothing twice. At
most the last piece of output comes again.

Run hvn auth login once or set HEAVEN_API_KEY."""
import json
import pathlib
import sys
from typing import Any, Mapping

from heaven import Heaven, SandboxJob

COMMAND = "for i in $(seq 30); do echo $i; sleep 1; done"


def save(saved: pathlib.Path, state: Mapping[str, Any]) -> None:
    # The file is always whole, also when the program ends right here.
    part = saved.with_suffix(".part")
    part.write_text(json.dumps(state))
    part.replace(saved)


def begin(client: Heaven, saved: pathlib.Path, keys: Mapping[str, str]) -> SandboxJob:
    # With the same keys, both answer what they made the first time.
    # Only this program uses this sandbox. It stops by itself after an hour,
    # whatever happens here.
    box = client.sandboxes.create(stop_after_seconds=3600, wait=False, idempotency_key=keys["create"])
    job = box.wait(timeout=None).exec(COMMAND, wait=False, idempotency_key=keys["exec"])
    save(saved, job.reference())
    return job


def main(client: Heaven, saved: pathlib.Path) -> None:
    if saved.exists():
        state = json.loads(saved.read_text())
    else:
        # Saved before they are used, or a second run could not know them.
        state = {"create": client.new_idempotency_key(), "exec": client.new_idempotency_key()}
        save(saved, state)
    job = client.sandboxes.reattach(state) if "job" in state else begin(client, saved, state)
    for chunk in job.stream():
        # Bytes, because a chunk can end in the middle of a character.
        sys.stdout.buffer.write(chunk.stdout_raw)
        sys.stdout.buffer.flush()
        save(saved, job.reference(after=chunk.next))
        if chunk.truncated:
            # If Heaven could not reach it just now, the next run still can.
            sys.exit("Some output is missing here. Run this again to go on.")
    ended = job.wait()
    # A command that was cancelled can have an exit code too, even 0.
    print("It ended with", ended.exit_code if ended.state == "finished" else ended.state)
    saved.unlink()
    client.sandboxes.get(job.sandbox_id).delete()


if __name__ == "__main__":
    main(Heaven(), pathlib.Path("reconnect.json"))

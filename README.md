# Heaven Python SDK

Fast, reliable, and cheap sandboxes for coding agents.

Run code in a Linux VM from Python. Commands keep running when you
disconnect, and you can [save the sandbox](https://heaven.dev/docs/saves) for later.

[Quickstart](https://heaven.dev/docs/getting-started) | [Python guide](https://heaven.dev/docs/sdks#python) | [Prices](https://heaven.dev/docs/spending#prices)

## Installation

```sh
python -m pip install heaven-sdk
```

Use Python 3.9 or newer. The SDK uses only the standard library. For
[asyncio](#in-an-event-loop), install `"heaven-sdk[async]"`, which adds
[httpx](https://www.python-httpx.org).

Version 0.11 uses a new API with new names. [Upgrade from 0.7](#upgrade-from-07)
lists them. Earlier versions keep working.

This release supports project sandboxes only. For legacy Computers and
pools, keep [version 0.7.0](https://github.com/heavendotdev/sdk-python/tree/v0.7.0)
and use `HEAVEN_DOMAIN=pools.heaven.dev` with a Computer key.
See [Moving from Heaven Computers](https://heaven.dev/docs/pools).

## Run a command

On your own computer, [install the CLI](https://heaven.dev/docs/cli#install)
and run `hvn auth login` once. The SDK uses the project you selected.
After `hvn project use`, restart your program.

For apps and CI, set `HEAVEN_API_KEY` to a [project key](https://heaven.dev/docs/keys#permissions)
with `create`, `status`, `exec`, `result` and `delete`. Live output also needs
`logs`, and files need `files`. A key takes precedence over your CLI
sign-in. For another deployment, also set `HEAVEN_DOMAIN`.

```python
from heaven import Heaven

api = Heaven().sandboxes
with api.create(stop_after_seconds=300) as box:
    job = box.exec("uname -s")
    if job.exit_code != 0:
        raise RuntimeError(job.stderr)
    print(job.stdout, end="")
```

The `with` block deletes its sandbox at the end, also when the sandbox does not
start in time or your code raises. If the delete fails, you get the code
`cleanup_failed`, and `error.sandbox` is the ID to delete. A program that is
killed deletes nothing. `stop_after_seconds` limits what that costs: Heaven
stops the sandbox 5 minutes after it started, which ends the charge. Its files
stay, for free, until you delete it.

`exec` takes a line of bash. For arguments that come from somewhere else, use
`exec_argv`. Each one reaches the program as it is, whatever is in it:

```python
box.exec_argv(["grep", "-r", pattern, "src"])
```

## Copy files, run and stream

```python
import sys

with api.create() as box:
    box.upload("./app", "/work/app")
    job = box.exec("pip install -r requirements.txt && pytest", cwd="/work/app", env={"CI": "1"},
                   on_stdout=sys.stdout.write, on_stderr=sys.stderr.write)
    box.download("/work/app/reports", "./reports")
```

**Commands** run in bash as root. `exec` waits until the command ends, however
long it takes. A command that exits with an error is a normal result, so check
`exit_code`. When the exit code does not say why a command ended,
`job.reason.code` does, such as `out_of_memory`. `stdin` gives the command up
to 1 MiB of input, or [send it later](#send-input-to-a-running-command). A lost
connection neither stops a command nor runs it twice.

**To end a command**, start it with `wait=False` and call `job.cancel()`. What is
left after 10 seconds is killed, or at once with `force=True`. `timeout` ends
only the wait. The command keeps running.

**To limit how long a command may run**, set `execution_timeout_seconds`, from 1
to 86400, on `exec` or `exec_argv`. Heaven then cancels it, also when your
program is gone:

```python
job = box.exec("make test", execution_timeout_seconds=600)
if job.state == "finished" and job.exit_code == 0:
    print("Passed.")
elif job.reason and job.reason.code == "execution_timeout":
    print("Too slow. So far:", job.stdout)
else:
    print("Failed:", job.stderr)
```

Look at `state` and not only at `exit_code`. A command that Heaven ended is
`cancelled`, and it can still exit with 0.

**Copies** take a file or a whole folder of any size, with its links and
permissions. Files of the same name are replaced and others stay. Nothing
changes until all of it has arrived, and a download never writes outside the
folder you name. The result lists what was `skipped` or `changed` meanwhile.

## In an event loop

`AsyncHeaven` has the same methods with the same options, to `await`:

```python
import asyncio
from heaven import AsyncHeaven

async def main() -> None:
    async with AsyncHeaven() as client:
        async with await client.sandboxes.create() as box:
            tests, lint = await asyncio.gather(box.exec("pytest"), box.exec("ruff check"))
            job = await box.exec("make", wait=False)
            async for chunk in job.stream():
                print(chunk.stdout, end="")

asyncio.run(main())
```

No request takes a thread, so one loop can wait for hundreds of sandboxes and
commands. Only a copy has a thread, for the local disk, and so does a `box.fs.read`
or `box.fs.write` of more than 1 MiB. `box.jobs.list()`, `api.iterate()` and
`box.fs.iterate()` are read with `async for`.

**Cancelling a task** ends its wait, as `timeout` does. A command that Heaven
has accepted goes on until you call `job.cancel()`. What nobody would know of is
ended too, which can take a few seconds:

- the sandbox that `create` or `fork` was making, and that of an `async with`
  block. One that [your own key](#keep-a-sandbox) found and that was used before
  stays,
- the command of an `exec` that was still being sent. With your own
  `idempotency_key` it goes on, and `box.result(key)` finds it.

If that is not certain, you get a `HeavenError` with the code `cleanup_failed`
and not a `CancelledError`. Its `sandbox`, `job` or `idempotency_key` says what
can be left. A copy that is already putting files in place ends first.

`Heaven` also has `create_async`, `exec_async`, `wait_async` and
`stream_async`, which need no extra. Each of their requests takes a thread.

## Send input to a running command

```python
job = box.exec("sort", stdin_open=True, wait=False)
for line in lines:
    job.write_stdin(line)
job.close_stdin()
print(job.wait().stdout)
```

`write_stdin` takes data of any size and returns once the command has it all,
so a command that is slow to read slows your program down. If it raises, call
it again with the same data. The command gets nothing twice. Until then other
data and `close_stdin` are refused with the code `stdin_conflict`, so a part never
looks like the whole.

Set `stdin_timeout_seconds` on `exec` to cancel the command when no input comes
for that long, for example because your program died. Then `job.state` is
`cancelled`. Look at it and not only at the exit code, which can be 143 or 0.
`job.stdin_offset()` says that you are still there.

A command that takes no more input, as `head -1` does, makes `write_stdin`
raise the code `stdin_closed`. A sandbox or a site from before this feature
refuses `stdin_open` with `sandbox_outdated` or `invalid_request`. Then nothing
ran, and you can pass `stdin` instead.

## Read, write and change files

```python
box.fs.write("notes.md", "# Notes\n")  # Text as UTF-8, or bytes.
content = box.fs.read("notes.md")  # Always bytes.
box.fs.copy_from_local("./data.csv", "data.csv")
box.fs.copy_to_local("report.pdf", "./report.pdf")
```

`read` and `write` take files of any size that fits in memory. `write` replaces a
file at once and whole. Its folder must exist, and it never puts a file in the
place of a folder. The copies are `box.upload` and `box.download` under another
name. They take whole folders too, and never hold a file in memory.

An `idempotency_key` on `write` is for up to 1 MiB. With more, `write` raises
`invalid_request` and sends nothing. A larger file goes in several requests. If
the sandbox does not confirm the last one, the code is `outcome_unknown`: look at
the path before you write it again. Do the same after a copy into the sandbox
whose error has `outcome_unknown` set. A larger `write` is also refused when a
symbolic link is at the path, which a smaller one replaces.

Reading a path with nothing there raises `path_not_found`. Some files, such as
those in `/proc`, do not say how large they are. If one has more than 1 MiB,
`read` raises `file_refused` rather than return only its start. Read it with a
command.

```python
for entry in box.fs.list("src"):
    print(entry.kind, entry.size, entry.path)
box.fs.search("src", "test_")  # Everything below src with that in its path.
box.fs.mkdir("build/logs", parents=True)
box.fs.rename("draft.md", "final.md")
digest = box.fs.edit("final.md", "teh", "the")  # The text must be there exactly once.
box.fs.edit("final.md", "TODO", "", expected_sha256=digest)  # Only if nothing else changed it.
box.fs.remove("build/logs")  # A file, a link or an empty folder.
```

`stat` and `exists` look at one path. Nothing there is the code
`path_not_found` for `stat`. A relative path starts in `/work`, and the entries
you get have absolute ones. `mkdir` and `rename` replace nothing and raise
`path_exists`. `edit` returns the SHA-256 digest of the new content. It takes
files of up to 1 MiB.

A sandbox that was started before Heaven had these calls answers
`sandbox_outdated`. Stop it and start it again. A pause does not help.

`list` and `search` read every page. `iterate` reads the next page once you get
to it, as `api.iterate()` does for `api.list()`.

`box.read_file` and `box.write_file` still work. They take up to 1 MiB.

## Keep a sandbox

`create` waits up to 5 minutes for the sandbox to run. If it does not start
in time, `create` deletes it and raises, so nothing can start later and
cost money unnoticed. Set `timeout`, in seconds, to wait for longer.

With an `idempotency_key` of your own, a `create` or `fork` that you send again
gets the same sandbox. If that has run since, it can hold work. It is then never
deleted for you, and the error says that it goes on. If it still waits for its
first start, it is deleted as above. So a key belongs to one operation. When two
programs use it at the same time, one can delete the sandbox that the other
waits for. `get_or_create`, below, is for a sandbox that they share.

When Heaven has no room, a start waits for free, for up to 24 hours. Set
`queue_timeout_seconds`, from 1 to 86400, on `create`, `start`, `resume` or
`fork` to give up sooner. A start that waited that long ends with the
reason `queue_expired`, costs nothing and raises `SandboxFailed`, and a
stopped or paused sandbox stays as it was. `SandboxTimeout` means instead
that your wait ended first.

```python
box = api.create("web", labels={"team": "web"})
box = box.pause()  # Keeps memory, programs and files.
box = box.resume()
box = box.stop()  # Keeps the files.
copy = box.fork("web-copy")
box.delete()
copy.delete()
```

A copy has the labels you give it, and none without them or with
`labels={}`. `copy_labels=True` gives it the original's as Heaven accepts
the fork, and `labels` then changes them: a value sets one and `""` leaves
one out. A repeat with the same idempotency key gets the same copy and
labels, even after the original's changed. It needs the status permission.
The original's labels never change.

```python
copy = box.fork("web-review", copy_labels=True, labels={"stage": "review", "run": ""})
```

**For one sandbox that several programs share**, use `get_or_create`. It looks
for the name first and only creates a sandbox when there is none. One that
exists stays as it is, so look at its state. Pass a name, because an ID is
refused:

```python
box, created = api.get_or_create("web", size="small")
box = box.wait()  # It can be queued, or on its way to another state.
if box.state == "paused":
    box = box.resume()
elif box.state == "stopped":
    box = box.start()
```

Unlike `create`, `get_or_create` never deletes a sandbox, because another
program can have it by then. If it does not start in time or the wait fails, it
can still run and cost money. `error.handle` or `error.sandbox` says which one
it is. In a `with` block it would be deleted at the end for everyone.

`box.state` is `queued`, `starting`, `running`, `pausing`, `stopping`,
`deleting`, `paused`, `stopped`, `deleted` or `failed`. When it is not what
you asked for, `box.reason` has a `code` and a `message`. `box.status` is the
whole answer of the API, including the price and the times. Storage is free.

A running sandbox can restart from the inside, after a `reboot` or a kernel
crash. Its programs end, and its files, its run and its charge go on.
`box.restarted_at` then says when, as an RFC 3339 time, and the reason is
`restarted_inside` while it runs. It is `None` when it has not restarted,
once a start or resume begins a new run, and from a Heaven that does not
report restarts. When the node it runs on stops answering, it stays
`running`, or `stopping` while a stop waits for the node, with the reason
`node_not_responding`: Heaven charges only the time the node confirms.
`not_responding` means instead that the sandbox itself hangs. None of
these reasons changes what the SDK does: a wait goes on until the state it
waits for, and nothing is sent again.

A nested sandbox can only stop, because its memory cannot be saved.

A sandbox runs until you stop or pause it. You can have it pause when nothing
uses it, or set an end time. Both can change at any time:

```python
box.update(idle_timeout_seconds=3600)  # Pause it after an hour without use. 0 is never.
box.update(stop_after_seconds=7200)  # Stop it 2 hours after it started. 0 is never.
```

A paused sandbox can also start from its files alone. Its programs are lost:
`box.start(discard_memory=True)`.

## Go on after a restart

Pass `wait=False` to get the sandbox or command as soon as Heaven has
accepted it. Save what finds it, and go on later, also with another SDK:

```python
import json

job = box.exec("pytest", wait=False)
for chunk in job.stream():
    save_output(chunk.stdout_raw)
    save(json.dumps(job.reference(after=chunk.next)))

# In another process:
job = api.reattach(json.loads(saved))
for chunk in job.stream():  # Only what came after chunk.next.
    save_output(chunk.stdout_raw)
print(job.wait().exit_code)
```

A reference is `{"sandbox": ..., "job": ..., "after": ...}`. It holds no key and
no address. `after` is up to you: the `next` of the last chunk that you are done
with, or nothing to begin at the start. Join `stdout_raw`, not `stdout`, because
a chunk can end in the middle of a character.

`reattach` reads only the command, so a key with `result` is enough, without
`status`. The job has a `sandbox_id` and no `sandbox`. When you need more than
the command, read its sandbox yourself, which takes `status`:

```python
box = api.get(job.sandbox_id)
```

After a lost connection `stream` goes on where it was. A chunk whose `truncated`
is set says that output is missing there. If it has no output at all, Heaven may
only have been unable to reach it. Its `next` then stays where it was, so a later
read asks for the same output again.

**When you have the sandbox**, `box.jobs` finds its commands. `get` takes the job
ID and the `next` of the last output that you are done with, and never runs
anything again:

```python
job = box.jobs.get(job_id, after=saved_next)
for chunk in job.stream():  # Only what came after it.
    save_output(chunk.stdout_raw)
```

If you lost the job ID, `list` has the commands of the last 90 days, newest first:

```python
for summary in box.jobs.list():
    print(summary.id, summary.submitted_at, summary.expired)
```

A submission can appear in the list even if the sandbox was too busy to run it.
It reads the next page once you get to it, and needs the `logs` permission.
It does not say what was run. When `expired` is set, Heaven no longer has the
output, and `get` raises `not_found`.

To start nothing twice, make the keys yourself and save them before you use
them. [One program](examples/reconnect.py) shows all of this. You can end it at
any point and run it again.

**Input after a restart.** When a command has input from elsewhere, the first
`write_stdin` raises the code `stdin_offset` instead of guessing where yours
belongs. Say so with `offset`, in one of two ways:

```python
job.write_stdin(rest, offset=job.stdin_offset())  # Go on after what the command has.
job.write_stdin(everything, offset=0)  # Send the same again. What it has is skipped.
```

Heaven does not compare what it skips. `close_stdin` then also needs `offset`,
the length of the whole input, unless you wrote its end yourself. The same goes
for an `exec` with an `idempotency_key` that you used before.

`api.get_run(box.run)` finds a start again, and `box.result(job_id)` a command.
With `wait=False` it is up to you to delete the sandbox.

Find sandboxes with `api.get("web")` or `api.list(state="running", labels={"team": "web"})`.

## Time limits

| Limit | What ends | How you see it |
| --- | --- | --- |
| `timeout` | Only your wait | `SandboxTimeout`. `error.handle.wait()` goes on waiting. |
| `queue_timeout_seconds` | A start that waits for room | `SandboxFailed`, with `error.handle.reason.code` `queue_expired` |
| `stdin_timeout_seconds` | A command whose input stopped coming | `job.state` is `cancelled` |
| `execution_timeout_seconds` | A command that runs for too long | `job.state` is `cancelled`, and `job.reason.code` is `execution_timeout` |

A command has no time limit of its own unless you set one.

## Errors and retries

When Heaven is busy or restarting, or when the connection is lost, the SDK
sends the request again up to three times. It waits a little longer each
time, and at least as long as Heaven asks for. No repeat is done twice:
changes carry an idempotency key, and a cancel, a copy and command input go by
their own IDs and offsets instead. Set `max_retries` to change the
number.

A wait, a stream or a copy that has begun goes on for up to 5 minutes while
Heaven cannot be reached, also when a proxy answers for it.
So a start that Heaven accepted is followed to its end with the same ID, and
nothing is created twice or deleted by mistake.

The client keeps up to 16 connections open for 90 seconds, so most requests
need no new one. Threads can share a client. A connection that Heaven closed
meanwhile is replaced at once, with the same request. If Heaven then refuses a
change, `outcome_unknown` is set, because the first one may have arrived. A
forked process opens its own connections, and a pickled client too. The client
uses `HTTPS_PROXY`, `NO_PROXY` and the system's proxy settings as they are when it
is made. `client.close()` closes the connections.

On macOS, a process that `fork()` made uses the system proxy settings its
parent last read. If it has none, it reads them in a new process. If that
fails, making the client raises `ValueError` rather than going without the
proxy. Set `HTTPS_PROXY`, or `NO_PROXY=*` for no proxy, to skip the system
settings.

A `HeavenError` has a `code` to branch on and a `message` to show. `retryable`
says whether the same request can succeed later, after `retry_after_seconds` if
that is set. `outcome_unknown` says that a change may have been made, because an
answer was lost, Heaven was restarting, or Heaven knows that it passed on an
earlier try. The `code` can then still be a refusal of the last one, such as
`wrong_state`. Send it again with its key to find out:

```python
try:
    box = api.create("web")
except HeavenError as error:
    if not error.outcome_unknown:
        raise
    box = api.create("web", idempotency_key=error.idempotency_key)
```

For a command, `error.job` is the ID to look for with `box.result`. When the
`code` is `outcome_unknown` too, which only `box.fs` raises, the
sandbox itself does not know, and the same key gets the same answer. Look at the
path then. Never just send a change with a new key. The SDK does not either.

`details` has all that Heaven said, also what this version does not know.

| Code | What it means |
| --- | --- |
| `insufficient_credit` | The workspace needs more credit. `missing_micros` says how much, in millionths of a US dollar. |
| `permission_missing` | The key lacks `permission`. |
| `wrong_state` | The sandbox is in `state`, which rules this out. |
| `memory_saved` | The sandbox is paused with its programs. Resume it, or start it with `discard_memory`. |
| `file_refused` | The file or folder could not be copied. The message says which and why. |
| `no_answer` | No usable answer came back. A change may have been made. Send it again with the same `idempotency_key` to find out. |
| `sandbox_failed` | The sandbox ended in another state than you asked for. `handle` is the sandbox. |
| `job_failed` | The command has no exit code, for example because the sandbox stopped. |
| `cleanup_failed` | The sandbox of a `with` block, or something new that you did not get, could not be ended. Delete `sandbox`, cancel `job`, or look for it with `idempotency_key`. |
| `stdin_closed` | The command takes no more input, so it did not get all of yours. |
| `stdin_offset` | The command may have input from elsewhere, or your `offset` is not where its input goes on or ends. `details["offset"]` is how much it has. |
| `stdin_conflict` | A `write_stdin` did not end, so call it again with the same data first. `details["offset"]` is where that data began. Or another program writes too, and then it is how much the command has. |
| `outcome_unknown` | The sandbox did not confirm a change of `box.fs`. Look at the path before you make it again. |
| `output_repeated` | A stream was about to go backwards. Read the result instead. |

See [all codes](https://heaven.dev/docs/reference/retries). A wait that takes
too long raises `SandboxTimeout`, and `error.handle.wait()` goes on waiting.
`error.handle.reason` says what a start waits for, such as `waiting_for_capacity`.

## More

- `api.iterate(state="running")` reads a long list of sandboxes page by page.
- `box.snapshot("base")` names the disk of a stopped or paused sandbox,
  including any credentials on it. `api.create(snapshot="base")` starts from it.
- `api.run_batch(commands, max_concurrency=4)` runs
  [each command in its own sandbox](https://heaven.dev/docs/sdks#batch). That is
  always a new one, so there is no `idempotency_key` for a batch. If some cannot be
  deleted, `error.details["sandboxes"]` has their IDs.
- `box.preview(3000)` gets a private web address for a port. Its `url` is for a
  browser. A program opens its `origin` with the headers from
  `client.preview_headers()`, where the client's key has the `preview` permission.
  A redirect to another site is not followed, so the key stays with Heaven. Its
  address is in the header `Heaven-Location`.
- `create`, `start`, `resume` and `fork` also take `stop_after_seconds` and
  [`idle_timeout_seconds`](https://heaven.dev/docs/sandboxes#idle).
- `outbound="off"` or `outbound="domains:github.com"` limits
  [what the sandbox can reach](https://heaven.dev/docs/sandboxes#outbound).
- `budget_micros` caps [what one sandbox may cost](https://heaven.dev/docs/spending#sandbox-cap).

## Upgrade from 0.7

| 0.7 | 0.11 |
| --- | --- |
| `seconds` | `stop_after_seconds` |
| `idle_seconds`, `on_idle` | `idle_timeout_seconds` |
| `request_id`, `new_request_id()` | `idempotency_key`, `new_idempotency_key()` |
| `connect(id)`, `ticket(ticket)` | `get(id)`, `get_run(run)` |
| `suspend()`, `destroy()` | `pause()`, `delete()` |
| `box.phase`, `persistence`, `pending` | `box.state` |
| `box.ticket` | `box.run` |
| `wait_durable()`, `checkpoint` | Not needed. The save is ready once the stop or pause returns |
| `job.job`, `job.text`, `job.output` | `job.id`, `job.stdout` and `job.stderr`, `job.stdout_raw` and `job.stderr_raw` |
| `job.pending` | `job.state == "running"` |
| `logs(job, offset)`, `stream(offset)` | `logs(job, after)`, `stream(after)`, with the `next` of an earlier read |
| `NotFoundError`, `ConflictError` and the other classes | `HeavenError` with a `code` |
| `error.kind`, `retry_after`, `operation_id` | `error.code`, `retry_after_seconds`, `run` or `job` |
| `client.request(...).data` | `client.request(...)` |
| `preview(port, expires_in=60)` | `preview(port, expires_in_seconds=60)` |
| `wallet()["available"]` and other amounts | `wallet()["available_micros"]` |
| `quote()`, `extend()` | Removed. Storage is free and never expires. |

Times are RFC 3339 text. `create` deletes a sandbox that does not start in
time, and `exec` waits until the command ends.

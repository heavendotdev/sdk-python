# Heaven Python SDK

Fast, reliable, and cheap sandboxes for coding agents.

Run code in a Linux VM from Python. Commands keep running when you
disconnect, and you can [save the sandbox](https://heaven.dev/docs/saves) for later.

[Quickstart](https://heaven.dev/docs/getting-started) | [Python guide](https://heaven.dev/docs/sdks#python) | [Prices](https://heaven.dev/docs/spending#prices)

## Installation

```sh
python -m pip install heaven-sdk
```

Use Python 3.9 or newer. The SDK uses only the standard library.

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
`logs`, and copying files needs `files`. A key takes precedence over your CLI
sign-in. For another deployment, also set `HEAVEN_DOMAIN`.

```python
from heaven import Heaven

api = Heaven().sandboxes
with api.create() as box:
    job = box.exec("uname -s")
    if job.exit_code != 0:
        raise RuntimeError(job.stderr)
    print(job.stdout, end="")
```

The `with` block always deletes its sandbox, also when the sandbox does not
start in time or your code raises.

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
to 1 MiB of input. A lost connection neither stops a command nor runs it twice.

**To end a command**, start it with `wait=False` and call `job.cancel()`. What is
left after 10 seconds is killed, or at once with `force=True`. `timeout` ends
only the wait. The command keeps running.

**Copies** take a file or a whole folder of any size, with its links and
permissions. Files of the same name are replaced and others stay. Nothing
changes until all of it has arrived, and a download never writes outside the
folder you name. The result lists what was `skipped` or `changed` meanwhile.

**In an event loop**, use `create_async`, `exec_async`, `wait_async`,
`stream_async` and `async with await api.create_async() as box`. Run anything
else in a thread, such as `await asyncio.to_thread(box.upload, "./app", "/work/app")`.

## Keep a sandbox

`create` waits up to 5 minutes for the sandbox to run. If it does not start
in time, `create` deletes it and raises, so nothing can start later and
cost money unnoticed. Set `timeout`, in seconds, to wait for longer.

```python
box = api.create("web", labels={"team": "web"})
box = box.pause()  # Keeps memory, programs and files.
box = box.resume()
box = box.stop()  # Keeps the files.
copy = box.fork("web-copy")
box.delete()
copy.delete()
```

`box.state` is `queued`, `starting`, `running`, `pausing`, `stopping`,
`deleting`, `paused`, `stopped`, `deleted` or `failed`. When it is not what
you asked for, `box.reason` has a `code` and a `message`. `box.status` is the
whole answer of the API, including the price and the times. Storage is free.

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
accepted it. Save its ID, and read it again later:

```python
box = api.create(wait=False)
box = api.get_run(box.run).wait()

job = box.exec("pytest", wait=False)
for chunk in box.result(job.id).stream():
    print(chunk.stdout, end="")
```

After a lost connection `stream` goes on where it was. In another process, pass
it the `next` of the last chunk you had.

With `wait=False` it is up to you to delete the sandbox.

Find sandboxes with `api.get("web")` or `api.list(state="running", labels={"team": "web"})`.

## Errors and retries

When Heaven is busy or restarting, or when the connection is lost, the SDK
sends the request again up to three times. It waits a little longer each
time, and at least as long as Heaven asks for. Every change carries an
idempotency key, so it is never done twice. Set `max_retries` to change the
number.

A `HeavenError` has a `code` to branch on and a `message` to show.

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
| `cleanup_failed` | A new sandbox did not start and could not be deleted. Delete it yourself. |

See [all codes](https://heaven.dev/docs/reference/retries). A wait that takes
too long raises `SandboxTimeout`, and `error.handle.wait()` goes on waiting.
`error.handle.reason` says what a start waits for, such as `waiting_for_capacity`.

## More

- `box.read_file` and `box.write_file` carry up to 1 MiB.
- `box.snapshot("base")` names the disk of a stopped or paused sandbox,
  including any credentials on it. `api.create(snapshot="base")` starts from it.
- `api.run_batch(commands, max_concurrency=4)` runs
  [each command in its own sandbox](https://heaven.dev/docs/sdks#batch).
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
| `wait_durable()`, `checkpoint` | `box.status["protected"]` |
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

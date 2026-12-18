# Heaven Python SDK

Fast, reliable, and cheap sandboxes for coding agents.

Run tests in a Linux VM from Python. Disconnect while a job runs,
retrieve its output by ID and [save the sandbox](https://heaven.dev/docs/saves) for later.

[Quickstart](https://heaven.dev/docs/getting-started) | [Python guide](https://heaven.dev/docs/sdks#python) | [Prices](https://heaven.dev/docs/spending#prices)

## Installation

Use Python 3.9 or newer and install the SDK with `python -m pip install heaven-sdk`.
The SDK uses only the standard library.

## Project sandboxes

For local development, [install the CLI](https://heaven.dev/docs/cli#install)
and run `hvn auth login` once. The SDK uses your selected project.
After `hvn project use`, restart your program.

For apps and CI, set `HEAVEN_API_KEY` to a [project key](https://heaven.dev/docs/keys#permissions)
with `create`, `status`, `exec`, `result` and `destroy`. A key takes precedence
over your CLI sign-in. For another deployment, also set `HEAVEN_DOMAIN` to
its API hostname.

This [example](https://github.com/heavendotdev/sdk-python/blob/main/examples/quickstart.py)
creates a sandbox with a 60-second running limit. It starts `uname -s`,
looks up the result by job ID, prints `Linux` and requests deletion on exit.

```python
from heaven import Heaven

api = Heaven().sandboxes
with api.create(seconds=60) as box:
    job = box.exec("uname -s", wait=False)
    result = box.result(job.job).wait()
    if result.exit_code != 0:
        raise RuntimeError(result.text)
    print(result.text, end="")
```

Use `await api.create_async()`, `async with` and `await box.exec_async("pwd")` in an event loop. For detached work save the ticket from `api.create(wait=False)` and call `api.ticket(ticket).wait()` later. Catch `SandboxTimeout` to recover its `handle`.

Check the current project and allowed actions with `api.project()`. For a suspended sandbox, `box.storage()` returns the storage record. Storage is free for paused sandboxes, stopped sandboxes and named snapshots. None of them expire. We’ll email you at least 30 days before introducing storage charges or retention limits.

### Fork a stopped sandbox

Use `child = stopped.fork()` on the handle returned by stop. The new sandbox
has its own disk, identity and bill. The parent stays stopped. The disk
copy includes saved credentials. Grant `fork` and `create`, plus `status`
to wait for the child.

### Stop, suspend and delete

`box.stop()` saves the sandbox's files and `box.start()` boots it again.
This works on the default size. `box.suspend()` also saves its memory, and
`box.resume()` continues where it left off. Suspend works on every
non-nested size.

```python
box = api.create(size="small", seconds=600)
box.suspend()
box = box.resume(size="small", seconds=600)
box.delete()
```

Start and resume keep the original size, nesting mode and template version.
For a prepared template, take `size`, `nested`, the template ID and its digest
from the same project offer in `hvn sandbox templates --json`.

```python
api.create(size=size, nested=nested, template=id, template_digest=digest)
```

`start()` and `resume()` take an optional `size` and `seconds`. A finished
stop and a finished suspend both end in phase `closed` with outcome
`suspended`, so the SDK also checks `persistence`. A stop must report
`files` and a suspend must report `memory`. A missing or different value
raises `SandboxFailed`, with the ticket in `operation_id` and the final
snapshot in `handle`. The SDK never falls back to another kind of save and
never sends a second change while it waits. `api.connect(id)` shows a saved
sandbox in phase `suspended` with its `persistence`.

`box.delete()` waits for outcome `destroyed`. `box.destroy()` does the same,
and the `with` block calls it on exit.

Each change takes `wait=False` to return the accepted snapshot at once,
`timeout` in seconds, and `request_id` for its idempotency key. Call
`.wait()` on that snapshot later. It polls the same ticket and makes the
same checks.

Sandbox names and IDs, tickets and job IDs are 1 to 64 ASCII letters,
digits, `-` or `_`. The SDK refuses any other value before sending. A
`request_id` passed to `exec` becomes the job ID, so it follows the same rule.

### Resume an interrupted wait

When a status read fails after acceptance, `HeavenError.operation_id` holds the
lifecycle ticket or command job ID. Reconnect with `api.ticket(ticket).wait()`
for a lifecycle change or `box.result(job).wait()` for a job.
After reconnecting to a start ticket, check that `box.phase` is
`running`. A cancelled start also ends the wait.

If you lost the first response before getting a ticket or job ID, retry
only with the original request ID and identical fields. A new ID can
start new work.

A timeout only stops the local wait. If creation times out before the
cleanup block starts, reconnect by ticket. `api.ticket(ticket).cancel()`
cancels a change that is still queued and needs the `cancel` scope. Delete
the sandbox if it started. Once entered, the block deletes its sandbox on
exit even if a command times out. To keep work across disconnects, create
the sandbox outside that block and save its stable ID and ticket.

List entries expose the RFC 3339 creation time in `box.created_at`, or
`None` when absent. The single-call file methods support up to 1 MiB. Read logs from
the next byte offset while pending. Web previews are private by default.
Only share an expiring link or make a preview public when intended.

Use `box.transfer` for [resumable transfers](https://heaven.dev/docs/files#resumable) under `/work`.
Keep the ticket returned by `start`. Send up to 512 KiB of bytes per chunk
and verify the whole file with a SHA-256 digest at `commit`.

### Limit outbound access

Use `outbound="off"` at creation to disable outbound access.
The setting survives a restart or resume. See [outbound access](https://heaven.dev/docs/sandboxes#outbound).

### Follow sandbox output

Start a detached command with the logs permission, then read combined output as bytes. To reconnect, pass the byte count already received to `stream`.

```python
for chunk in job.stream():
    print(chunk)
```

Use `sandboxes.run_batch` to [run commands in temporary sandboxes](https://heaven.dev/docs/sdks#batch) with a concurrency limit and automatic cleanup.

Use `wait_for_durable=True` with `snapshot` on a stopped sandbox to [reuse installed dependencies](https://heaven.dev/docs/sdks#prepare) after the backup is verified. Remove saved credentials first.

To [pause after five quiet minutes](https://heaven.dev/docs/sandboxes#idle), pass `idle_seconds=300, on_idle="memory"` at creation. Use the files mode with nested VMs.

Use `budget_micros` at creation to [cap lifetime sandbox compute](https://heaven.dev/docs/spending#sandbox-cap) in US microdollars. Each run must fit the remaining amount.

## Legacy Computers

[Export your work](https://pools.heaven.dev/docs/snapshots#export) before
Computers and pools close at the end of December 23, 2026 UTC.
See [Moving from Heaven Computers](https://heaven.dev/docs/pools).

For legacy requests only, set `HEAVEN_DOMAIN=pools.heaven.dev` and provide
your existing Computer API key through `HEAVEN_API_KEY` in the same process.
Keep these settings separate from sandbox clients. Never send a project
key to the legacy service.

```python
from heaven import Heaven

client = Heaven()

created = client.computers.create("blog", pool="web")
op = client.operations.wait(created.operation)        # up to 10 minutes
result = client.exec("blog", "uname -a")
print(result.exit_code, result.text)

for c in client.computers.iter(pool="web", states=["failed"]):
    print(c.name, c.state_message)

client.computers.delete("blog")
```

| Method | Request | Answers |
| --- | --- | --- |
| `computers.list(pool=, tag=, pattern=, states=, shared=, organization=, limit=, after=)` | `GET /v1/computer/` | `ComputerPage`: `computers`, `total` and `next` |
| `computers.iter(page_size=100, **filters)` | the same, page by page | each `Computer` |
| `computers.get(name)` | `GET /v1/computer/?computer=NAME` | `ComputerDetails`, with its latest `operations` |
| `computers.create(name, pool=, request_id=, **fields)` | `POST /v1/computer/create` | `Accepted`: `operation`, `request_id`, `ssh_dest` and `url` |
| `computers.delete(*names, request_id=)` | `POST /v1/computer/delete` | `DeleteResult`: one result per Computer |
| `operations.get(id)`, `operations.wait(id_or_op, timeout=600)` | `GET /v1/operation/` | `Operation` or `OperationGroup` |
| `exec(computer, command, stdin=)` | `POST /v1/computer/exec` | `ExecResult`: `output` (bytes), `exit_code` and `text` |
| `exec_stream(computer, command, stdin=, timeout=3660)` | the same, `Accept: application/x-ndjson` | `ExecStream`: each `OutputChunk` as it is written, then `exit_code` |
| `files.upload(computer, path, source, mode=)`, `files.upload_file(computer, local_path, path, mode=)` | `POST /v1/computer/exec?upload=PATH`, the file as the body | `UploadResult`: `path` and `bytes` |
| `files.download(computer, path, out)`, `files.download_file(computer, path, local_path)` | `GET /v1/computer/exec?download=PATH` | the bytes written |
| `command(name, fields, request_id=)` | the command's route in the catalog | `Response`: `data` and headers |

Each typed answer keeps the whole decoded `data` in `raw`, so a field
Heaven adds is there before the SDK names it. `create()` makes one
Computer. For `count`, `names` or `dry_run`, and for every other command,
use `command()` with the fields as the
[command reference](https://pools.heaven.dev/docs/reference/commands) names them:

```python
client.command("pool rename", {"pool": "web", "name": "www"})
client.command("restart", {"computers": ["a", "b"]})
client.command("pool view", {"pool": "web"}).data
```

`command()` reads the catalog (`GET /v1/command/`) once, the way the `heaven`
program does, and sends each command to its route. A command added to
Heaven works without a new SDK release.

### Streamed exec

`exec_stream` gives a command's output as it is written, standard output
and standard error apart, for a command that runs longer than `exec`'s 30
seconds (up to the lobby's hour) or whose output you want as it comes:

```python
with client.exec_stream("blog", "make test") as run:
    for chunk in run:  # OutputChunk: stream is "stdout" or "stderr", data is bytes
        (sys.stderr if chunk.stream == "stderr" else sys.stdout).buffer.write(chunk.data)
    print("exit", run.exit_code)  # or: run.copy_to(sys.stdout.buffer, sys.stderr.buffer)
```

- `data` is bytes as written, not whole lines. A non-zero exit is
  `exit_code`, not an exception.
- A refusal before the command starts (a missing or paused Computer, a key
  without `exec`, a busy host) raises the usual `HeavenError` subclass from
  `exec_stream` itself.
- Once output has begun, a stream that ends without an exit status raises
  `ExecStreamError`, an `UnknownOutcomeError`, while you read it.
  `from_heaven` is true for the lobby's own error line, whose message says
  what happened, and false for a connection cut, a line that cannot be
  read, or the timeout. The command may have run: check inside the
  Computer before running it again.
- It is sent once and never again, and output already given is not given
  again.
- Leaving the `with` block, or breaking out of the loop, before the exit
  status ends the request, which stops the command. `close()` from another
  thread does too.
- `timeout` bounds the whole stream (61 minutes: the lobby stops a streamed
  command after an hour, and the minute more lets its last line arrive),
  apart from the client's `timeout` for other requests.

### Files

```python
client.files.upload_file("blog", "site.tar", "/srv/site.tar", mode=0o644)
client.files.upload("blog", "/etc/app.conf", b"port = 8080\n")
client.files.download_file("blog", "/var/log/app.log", "app.log")
client.files.download("blog", "/var/log/app.log", sys.stdout.buffer)
```

Files move as `scp` moves them, as the user a command runs as, and need
what `exec` needs: the `exec` command and a running Computer. They stream,
so a file of any size takes the same memory, and a transfer takes as long
as it keeps moving: the client's `timeout` bounds a wait with no progress,
not the whole transfer.

- **Upload.** The source is bytes, a binary file (sent from where it
  stands), or an iterable of bytes read to its end. A refusal (a missing
  Computer, a path it may not write) arrives before any of it is read.
  Heaven writes beside the old file and renames over it once the bytes are
  whole, so a refused or broken upload leaves the old file as it was.
  `mode` (`0o644` or `"0644"`) sets the permissions; without it a file
  already there keeps its own.
- **Sending an upload again** is harmless, so one whose connection failed
  is sent again when its source can be read again: bytes, or a file that
  can seek (`upload_file`'s is). A pipe, a socket or a generator is read
  once. Its answer lost after it was sent whole is `UnknownOutcomeError`
  (read the file to see whether it changed); broken before then, it is
  `UnavailableError`, and the file is unchanged. An error from the source
  itself is raised as it is.
- **Download.** A missing or unreadable file is refused (`NotFoundError`,
  `DeniedError`) before any byte. `download` writes to any binary file as
  the bytes arrive and answers how many it wrote; one cut short raises
  `DownloadCutError` (an `UnavailableError`, with `bytes`, how many
  arrived) after writing those, so a caller that keeps what it wrote
  discards it then. `download_file` writes beside the local file and
  renames over it once whole, keeping a replaced file's permissions, so a
  refusal or a download cut short leaves a file already there as it was;
  one cut short starts over. `download` is sent again only while no byte
  has arrived.
- Uploads and downloads connect directly: unlike other requests, they
  don't go through a proxy set in `HTTPS_PROXY`.

### Errors

A refusal raises one subclass of `HeavenError` for each `kind`:
`InvalidError`, `UnauthenticatedError`, `DeniedError`,
`PaymentRequiredError`, `NotFoundError`, `ConflictError`,
`OverCapacityError`, `BusyError`,
`RateLimitedError`, `UnavailableError` and `UnknownOutcomeError`. Each keeps
every field the lobby sent: `message`, `status`, `request_id`,
`operation_id`, `url` (the payment page), `action` (`command` and `line`,
the command the message suggests), `retry_after`, and `heaven_request_id`,
which you quote to support. The `error` object as sent is in `body`.

```python
from heaven import HeavenError, PaymentRequiredError

try:
    client.command("pool start", {"pool": "web"})
except PaymentRequiredError as e:
    print("Pay at", e.url)
except HeavenError as e:
    print(e.kind, e.message, e.action.line if e.action else "")
```

A delete that some Computers refuse is not raised. Each refused Computer's
`error` is in `result.failed`. A command that exits non-zero in `exec` is
its result (`exit_code`), not an error.

### Retries and request IDs

A change that takes a request ID (`create`, `delete`, `restart`, the
snapshot changes and purchases: [HTTP API guide](https://pools.heaven.dev/docs/reference/retries))
always carries one as its `Idempotency-Key`. The SDK makes the ID when you
pass none, and the answer and any error carry it. Sending the change again
with the same ID answers the first attempt. It never makes a second
Computer, operation or purchase.

```python
rid = Heaven.new_request_id()
try:
    client.computers.create("blog", pool="web", request_id=rid)
except UnknownOutcomeError:
    client.computers.create("blog", pool="web", request_id=rid)  # the same create
```

The SDK sends a request again by itself, up to `max_retries` (2) more times,
waiting `retry_after` (from the body or `Retry-After`) or backing off from
half a second. A `retry_after` over `max_retry_wait` (30 s) is raised at
once.

| Request | Sent again after |
| --- | --- |
| A read (`GET`), or a change with a request ID | a lost connection, a timeout, an answer that isn't Heaven's (a proxy's 429 or 5xx, or one cut short), or Heaven's `busy`, `rate_limited`, `unavailable` or `unknown` |
| Any other change, `exec` included | a connection that was never made, or Heaven's own `busy`, `rate_limited` or `unavailable`, which say nothing changed |

A change without a request ID whose answer is lost, cut short or not
Heaven's raises `UnknownOutcomeError` and is never sent again. A command in
`exec` may have run, so check inside the Computer before repeating it.
`request()`, the low-level call under every method, follows the same
rules by default. It refuses `retry="idempotent"` for a change without a
`request_id`.

### The credential

- The key goes only to the client's origin, over HTTPS. `http://` is
  refused except to a loopback address (tests).
- Redirects are never followed. A 3xx is raised as `HeavenError` with
  `kind` `"redirect"`, so neither the key nor a change's body goes
  anywhere else.
- `request()` takes only a path on that origin. A path with its own host,
  query, fragment or `..` is refused.
- `repr(client)` shows the origin, never the key.

### Not in this version

- Resuming a streamed `exec` whose stream was cut.
- `export`, a Computer's whole disk.
- Live reads (`/v1/events`) and the operation stream.
- Typed methods beyond Computers, operations and `exec`. `command()` reaches
  the rest.
- Async. Each request opens its own connection (`urllib`).

## Tests

```sh
python3 -m unittest discover -s sdk/python/tests
```

The tests run the SDK against a stand-in lobby on a loopback port, with a
dummy key. Its answers in `tests/fixtures` are copied from the lobby's own
(`web/apps/docs/generated/responses.json`). In this repository a test fails
when they, or the routes the SDK sends to, differ from the lobby's
(`tests/api_routes.json`, `internal/commandinput/request_id_commands.json`).
When that happens, copy them again.

# Heaven Python SDK

Create Linux sandboxes and run commands in them from Python.

## Install

```sh
python -m pip install heaven-sdk
```

Use Python 3.9 or newer. For asyncio, install `"heaven-sdk[async]"` and use
`AsyncHeaven`. It has the same methods, to `await`.

## Sign in

On your computer, the SDK uses the CLI's sign-in and the project you chose
with `hvn project use`. [Install the CLI](https://heaven.dev/docs/cli#install)
and sign in once:

```sh
hvn auth login
```

In an app, a CI job or on a server, set `HEAVEN_API_KEY` to a
[project key](https://heaven.dev/docs/keys#create). The first program needs the
permissions `create`, `status`, `exec`, `result` and `delete`.

## Run a command

```python
from heaven import Heaven

api = Heaven().sandboxes
with api.create(stop_after_seconds=300) as box:
    job = box.exec("uname -s")
    if job.exit_code != 0:
        raise RuntimeError(job.stderr)
    print(job.stdout, end="")
```

It creates a sandbox, runs `uname -s` in it, prints `Linux` and deletes the
sandbox when the `with` block ends, also when your code fails. It costs less
than a cent.

If the delete fails, you get an error and the sandbox can still be there. A
program that is killed deletes nothing. The end time limits what that costs:
Heaven stops the sandbox 5 minutes after it started. Its files stay, for free,
until you delete it.

## Read the result

```python
job = box.exec("npm test", cwd="/work/app", env={"CI": "1"},
               on_stdout=lambda text: print(text, end=""))
if job.state != "finished" or job.exit_code != 0:
    raise RuntimeError(job.stderr)
```

`exec` runs a line of bash as root and waits until it ends. A command that
fails still returns a result. It succeeded when its `state` is `finished` and
its exit code is 0.

To pass text that you didn't write, such as a file name, give each argument to
`exec_argv`. Bash runs none of it:

```python
box.exec_argv(["grep", "-rnF", "--", text, "/work/app"])
```

## Come back to a command

```python
box = api.create(stop_after_seconds=3600)
job = box.exec("npm test", wait=False)
print(box.id, job.id)
```

With `wait=False`, `exec` returns once the command has started. The command
and its sandbox go on when your program ends. Another program finds them by
their IDs:

```python
box = api.get(sandbox_id)
job = box.jobs.get(job_id).wait()
print(job.stdout, end="")
box.delete()
```

`job.cancel()` ends a command and everything it started.

## Read and write files

```python
box.fs.write("/work/app/config.json", json.dumps(config))
data = box.fs.read("/work/app/config.json")  # bytes
box.fs.copy_from_local("./app", "/work/app")
box.fs.copy_to_local("/work/app/dist", "./dist")
```

A key needs the `files` permission. `write` replaces the whole file, and its
folder must exist. The copies take a file or a whole folder of any size.

## Pause, stop and resume

```python
box = box.pause()  # Keeps memory, programs and files.
box = box.resume()
box = box.stop()  # Keeps the files.
box = box.start()
box.delete()  # Removes the files too.
```

Each call returns the sandbox in its new state. A paused or stopped sandbox
costs nothing. To pause it after an hour without use, call
`box.update(idle_timeout_seconds=3600)`.

## Open a preview

```python
from urllib.request import Request, urlopen

heaven = Heaven()
web = box.preview(3000)
page = urlopen(Request(web["origin"] + "/", headers=heaven.preview_headers()))
```

`web["url"]` opens the app on port 3000 in a browser, for people in the
project. A program needs a key with the `preview` permission.

## Errors

```python
from heaven import HeavenError

try:
    api.create("worker")
except HeavenError as error:
    if error.code != "insufficient_credit":
        raise
    print(error.message)
```

An error from Heaven has a `code` to branch on and a `message` to show. The SDK
sends a request again up to five times when Heaven is busy or the connection
is lost. A call that failed can still have made its change. Then
`error.outcome_unknown` is true, and the same call with `error.idempotency_key`
gets what became of the first one. See [retries](https://heaven.dev/docs/reference/retries#retry).

The [SDK guide](https://heaven.dev/docs/sdks) has the rest.

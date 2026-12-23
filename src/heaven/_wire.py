"""How the options of this SDK become the fields of the generated contract,
and what it needs of an answer. ``_contract`` has every request and answer."""
from __future__ import annotations

import re
import typing
import urllib.parse
from functools import lru_cache
from typing import Any, Dict, Mapping, Optional, Sequence, Tuple, Union

from . import _contract

# The largest file that one request carries.
FILE = 1024 * 1024
# The most data that one step of a transfer carries.
PART = 512 * 1024
#: One part of a path, or an idempotency key. A value that could change the
#: address is refused before anything is sent.
segment = _contract._id


def create_request(name: Optional[str] = None, **options: Any) -> _contract.Request:
    if "wait_seconds" in options:
        raise TypeError("wait_seconds is not an option. Use wait and timeout.")
    return _contract.create_request(name=name, **options)


def list_fields(state: Union[str, Sequence[str], None], labels: Optional[Mapping[str, str]]) -> Dict[str, Any]:
    """What chooses the sandboxes of a list, the same for each page."""
    return {"state": state if isinstance(state, str) or state is None else ",".join(state),
            "label": ",".join(f"{name}:{value}" for name, value in (labels or {}).items()) or None,
            "limit": _contract.MAX_PAGE}


def exec_request(sandbox: str, command: str, *, cwd: Optional[str], env: Optional[Mapping[str, str]],
                 stdin: Union[str, bytes, None], stdin_open: bool, stdin_timeout_seconds: Optional[int],
                 execution_timeout_seconds: Optional[int], hold: int) -> _contract.Request:
    text, encoding = (stdin, None) if stdin is None or isinstance(stdin, str) else _contract.encoded(stdin)
    # A Heaven from before stdin_open or execution_timeout_seconds refuses the
    # field, so only a command that needs it names it.
    return _contract.exec_request(sandbox, command=command, cwd=cwd, env=env, stdin=text, encoding=encoding,
                                  stdin_open=stdin_open or None, stdin_timeout_seconds=stdin_timeout_seconds,
                                  execution_timeout_seconds=execution_timeout_seconds, wait_seconds=hold or None)


def command_line(argv: Sequence[str]) -> str:
    """One bash command that runs a program with exactly these arguments.
    Each is quoted, also a harmless one: unquoted, a first word such as
    ``time`` or ``A=b`` would mean something to bash."""
    if isinstance(argv, (str, bytes)) or not argv or any(not isinstance(arg, str) for arg in argv):
        raise ValueError("Pass a list of strings: the program, then each of its arguments. Nothing was sent.")
    if any("\0" in arg for arg in argv):
        raise ValueError("An argument cannot contain a null character. Nothing was sent.")
    return " ".join("'" + arg.replace("'", "'\\''") + "'" for arg in argv)


def file_path(path: str) -> str:
    if not isinstance(path, str) or not path:
        raise ValueError("Pass the path as text that is not empty. Nothing was sent.")
    return path


def file_content(data: Union[str, bytes]) -> bytes:
    """What goes into a file. Text is UTF-8."""
    if isinstance(data, str):
        return data.encode()
    if not isinstance(data, (bytes, bytearray, memoryview)):
        # bytes(3) would be three zeros.
        raise ValueError(f"Pass the content as text or bytes, not {type(data).__name__}. Nothing was sent.")
    return bytes(data)


def job_reference(value: Mapping[str, Any]) -> Tuple[str, str, Optional[str]]:
    """The sandbox, the job and the cursor of a saved reference."""
    if not isinstance(value, Mapping):
        raise ValueError('Pass a reference such as {"sandbox": ..., "job": ...}, decoded from its JSON. Nothing was sent.')
    after = value.get("after")
    if after is not None and not isinstance(after, str):
        # 0 and False too: they would quietly start over.
        raise ValueError(f"The after {after!r} of a reference is not text, as the next of an earlier read is. Nothing was sent.")
    return segment(value.get("sandbox", ""), "sandbox"), segment(value.get("job", ""), "job"), after or None


def with_origin(preview: Dict[str, Any]) -> Dict[str, Any]:
    """Add the app's own address if the answer lacks it. A private preview's
    ``url`` is the page that signs people in first."""
    if preview.get("origin"):
        return preview
    url = urllib.parse.urlsplit(preview.get("url") or "")
    hosts = urllib.parse.parse_qs(url.query).get("host", []) if preview.get("visibility") == "private" else [url.netloc]
    return {**preview, "origin": "https://" + hosts[0]} if hosts and hosts[0] else preview


# ---- Answers

# The fields that the SDK reads of an answer, which it cannot do without. One
# with a question mark can be missing or null. Everything else goes to the
# caller as it came, so an answer of an older or a newer Heaven is fine.
_READS: Dict[Any, str] = {
    _contract.Sandbox: "sandbox name state run labels created_at reason?",
    _contract.SandboxPage: "sandboxes next_cursor?",
    _contract.Job: "job state exit_code encoding stdout stderr truncated next sandbox? stdout_bytes? stderr_bytes? reason?",
    _contract.JobPage: "jobs next_cursor?",
    _contract.JobSummary: "job submitted_at expired",
    _contract.Reason: "code message",
    _contract.InputResult: "offset closed",
    _contract.FSPage: "entries next_cursor? next?",
    _contract.FSEntry: "path kind size",
    _contract.FSStat: "entry",
    _contract.FSExists: "exists",
    _contract.FSChange: "sandbox",
    _contract.FSEditResult: "sandbox sha256",
    _contract.TransferResult: "run data? growing? files? skipped? changed?",
    _contract.UploadResult: "bytes",
    _contract.PreviewList: "previews",
    _contract.WithdrawResult: "withdrawn",
    _contract.SnapshotList: "snapshots",
}
# The answer of each operation that the SDK reads itself.
_ANSWERS: Dict[str, Any] = {
    **dict.fromkeys(("create", "status", "run", "start", "stop", "pause", "resume", "fork", "update", "cancel", "delete"),
                    _contract.Sandbox),
    **dict.fromkeys(("exec", "result", "logs", "cancel_job"), _contract.Job),
    **dict.fromkeys(("fs_list", "fs_search"), _contract.FSPage),
    "list": _contract.SandboxPage,
    "jobs": _contract.JobPage,
    "input": _contract.InputResult,
    "fs_stat": _contract.FSStat,
    "fs_exists": _contract.FSExists,
    **dict.fromkeys(("fs_mkdir", "fs_remove", "fs_rename"), _contract.FSChange),
    "fs_edit": _contract.FSEditResult,
    "transfer": _contract.TransferResult,
    "upload": _contract.UploadResult,
    "previews": _contract.PreviewList,
    "withdraw": _contract.WithdrawResult,
    "snapshots": _contract.SnapshotList,
}


def usable(operation: str, answer: Any) -> bool:
    """Whether an answer has what the SDK reads of it. One that does not is
    no answer: something else gave it, or a part of it got lost."""
    if operation not in _ANSWERS:
        return True
    if not _fits(answer, _ANSWERS[operation]):
        return False
    if operation == "input":
        return bool(answer["offset"] >= 0)
    if operation == "fs_edit":
        # The next edit expects it, and an empty one is no expectation.
        return re.fullmatch("[0-9a-f]{64}", answer["sha256"]) is not None
    encoded: Tuple[str, ...] = ()
    if operation == "transfer":
        encoded = (answer.get("data") or "",)
    elif _ANSWERS[operation] is _contract.Job and answer["encoding"] == "base64":
        encoded = answer["stdout"], answer["stderr"]
    try:
        for text in encoded:
            _contract.decoded(text, "base64")
    except ValueError:
        return False
    return True


_hints = lru_cache(None)(typing.get_type_hints)


def _fits(value: Any, kind: Any) -> bool:
    form, inner = typing.get_origin(kind), typing.get_args(kind)
    if form is Union:
        return any(_fits(value, one) for one in inner)
    if form is list:
        return isinstance(value, list) and all(_fits(item, inner[0]) for item in value)
    if form is dict or hasattr(kind, "__required_keys__"):  # a TypedDict
        if not isinstance(value, dict):
            return False
        for name in _READS.get(kind, "").split():
            field = name.rstrip("?")
            if field != name and value.get(field) is None:
                continue
            if field not in value or not _fits(value[field], _hints(kind)[field]):
                return False
        return True
    # In Python True is an int, and in JSON it is not.
    return isinstance(value, kind) and (kind is bool or not isinstance(value, bool))

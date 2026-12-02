"""Typed views of the answers the SDK's convenience methods return.

Each keeps the fields a program commonly reads as attributes and the whole
decoded ``data`` in ``raw``, so a field Heaven adds later is there without
an SDK release. Unknown fields are ignored, as the API asks of clients.
"""
from __future__ import annotations

import base64
from dataclasses import dataclass, field
from typing import Any, Dict, List, Mapping, Optional, Union

from .errors import HeavenError, error_from_body

#: Operation states after which nothing more happens to it.
FINISHED_STATES = frozenset({"complete", "failed", "superseded"})


def _str(m: Mapping[str, Any], key: str) -> Optional[str]:
    v = m.get(key)
    return v if isinstance(v, str) else None


@dataclass(frozen=True)
class Operation:
    """An accepted change to one Computer (``GET /v1/operation/``).

    ``state`` is ``accepted`` (saved, unfinished), ``complete``, ``failed``
    or ``superseded``. Accepted work continues after the client disconnects.
    """

    id: str
    kind: str
    computer_id: str
    state: str
    revision: int = 0
    message: Optional[str] = None
    error_code: Optional[str] = None
    created_at: Optional[str] = None
    completed_at: Optional[str] = None
    raw: Dict[str, Any] = field(default_factory=dict, repr=False, compare=False)

    @property
    def done(self) -> bool:
        """Whether the operation reached a final state."""
        return self.state in FINISHED_STATES

    @property
    def ok(self) -> bool:
        """Whether the operation finished and succeeded."""
        return self.state == "complete"

    @classmethod
    def from_json(cls, m: Mapping[str, Any]) -> "Operation":
        return cls(
            id=str(m.get("id", "")),
            kind=str(m.get("kind", "")),
            computer_id=str(m.get("computer_id", "")),
            state=str(m.get("state", "")),
            revision=int(m.get("revision") or 0),
            message=_str(m, "message"),
            error_code=_str(m, "error_code"),
            created_at=_str(m, "created_at"),
            completed_at=_str(m, "completed_at"),
            raw=dict(m),
        )


@dataclass(frozen=True)
class OperationGroup:
    """A change spanning several Computers or account steps (a pool
    snapshot, a split, an account deletion). Its state is its members'."""

    id: str
    kind: str
    state: str
    operations: List[Operation]
    message: Optional[str] = None
    created_at: Optional[str] = None
    completed_at: Optional[str] = None
    raw: Dict[str, Any] = field(default_factory=dict, repr=False, compare=False)

    @property
    def done(self) -> bool:
        return self.state in FINISHED_STATES

    @property
    def ok(self) -> bool:
        return self.state == "complete"

    @classmethod
    def from_json(cls, m: Mapping[str, Any]) -> "OperationGroup":
        return cls(
            id=str(m.get("id", "")),
            kind=str(m.get("kind", "")),
            state=str(m.get("state", "")),
            operations=[Operation.from_json(o) for o in m.get("operations") or []],
            message=_str(m, "message"),
            created_at=_str(m, "created_at"),
            completed_at=_str(m, "completed_at"),
            raw=dict(m),
        )


def operation_from_view(data: Mapping[str, Any]) -> Union[Operation, OperationGroup]:
    """The operation or group in an ``operation view`` answer."""
    op = data.get("operation") or {}
    if "computer_id" in op:
        return Operation.from_json(op)
    return OperationGroup.from_json(op)


@dataclass(frozen=True)
class Accepted:
    """A change Heaven accepted for one Computer: its operation and the
    request ID that identifies it across retries.

    ``name``, ``ssh_dest`` and ``url`` are set for a create, a copy or a
    reset; ``notes`` says what else the change kept or changed.
    """

    operation: Operation
    request_id: str
    name: Optional[str] = None
    ssh_dest: Optional[str] = None
    url: Optional[str] = None
    notes: List[str] = field(default_factory=list)
    raw: Dict[str, Any] = field(default_factory=dict, repr=False, compare=False)

    @classmethod
    def from_json(cls, m: Mapping[str, Any]) -> "Accepted":
        return cls(
            operation=Operation.from_json(m.get("operation") or {}),
            request_id=str(m.get("request_id", "")),
            name=_str(m, "name"),
            ssh_dest=_str(m, "ssh_dest"),
            url=_str(m, "url"),
            notes=[str(n) for n in m.get("notes") or []],
            raw=dict(m),
        )


@dataclass(frozen=True)
class Computer:
    """One Computer as a list (``GET /v1/computer/``) shows it."""

    id: str
    name: str
    pool: str
    state: str
    access: str
    pool_id: Optional[str] = None
    state_message: Optional[str] = None
    ssh_dest: Optional[str] = None
    url: Optional[str] = None
    tags: List[str] = field(default_factory=list)
    created_at: Optional[str] = None
    raw: Dict[str, Any] = field(default_factory=dict, repr=False, compare=False)

    @classmethod
    def from_json(cls, m: Mapping[str, Any]) -> "Computer":
        return cls(
            id=str(m.get("id", "")),
            name=str(m.get("name", "")),
            pool=str(m.get("pool", "")),
            state=str(m.get("state", "")),
            access=str(m.get("access", "")),
            pool_id=_str(m, "pool_id"),
            state_message=_str(m, "state_message"),
            ssh_dest=_str(m, "ssh_dest"),
            url=_str(m, "url"),
            tags=[str(t) for t in m.get("tags") or []],
            created_at=_str(m, "created_at"),
            raw=dict(m),
        )


@dataclass(frozen=True)
class ComputerPage:
    """A list of Computers: ``total`` match the filters; ``next`` is the
    ``after`` of the next page, ``None`` on the last."""

    computers: List[Computer]
    total: int
    next: Optional[str] = None
    raw: Dict[str, Any] = field(default_factory=dict, repr=False, compare=False)

    @classmethod
    def from_json(cls, m: Mapping[str, Any]) -> "ComputerPage":
        return cls(
            computers=[Computer.from_json(c) for c in m.get("computers") or []],
            total=int(m.get("total") or 0),
            next=_str(m, "next"),
            raw=dict(m),
        )


@dataclass(frozen=True)
class ComputerDetails:
    """One Computer read by name (``GET /v1/computer/?computer=NAME``), with
    its latest operations. ``raw`` holds the rest (access, ports, snapshots,
    and the parts named in ``withheld`` or ``unavailable``)."""

    id: str
    name: str
    state: str
    pool: Optional[str]
    state_message: Optional[str]
    ssh_dest: Optional[str]
    url: Optional[str]
    operations: List[Operation]
    withheld: List[str] = field(default_factory=list)
    raw: Dict[str, Any] = field(default_factory=dict, repr=False, compare=False)

    @classmethod
    def from_json(cls, m: Mapping[str, Any]) -> "ComputerDetails":
        view = m.get("computer") or {}
        saved = view.get("computer") or {}
        return cls(
            id=str(saved.get("id", "")),
            name=str(saved.get("name", "")),
            state=str(view.get("state", "")),
            pool=_str(view, "pool_name"),
            state_message=_str(view, "state_message"),
            ssh_dest=_str(view, "ssh_dest"),
            url=_str(view, "url"),
            operations=[Operation.from_json(o) for o in m.get("operations") or []],
            withheld=[str(w) for w in m.get("withheld") or []],
            raw=dict(m),
        )


@dataclass(frozen=True)
class Deleted:
    """One Computer's part of a delete: its operation, or the refusal that
    left it as it was (``error``, not raised)."""

    computer_id: str
    computer_name: str
    operation: Optional[Operation]
    error: Optional[HeavenError]
    raw: Dict[str, Any] = field(default_factory=dict, repr=False, compare=False)

    @classmethod
    def from_json(cls, m: Mapping[str, Any]) -> "Deleted":
        target = m.get("computer") or {}
        op = m.get("operation")
        err = m.get("error")
        return cls(
            computer_id=str(target.get("id", "")),
            computer_name=str(target.get("name", "")),
            operation=Operation.from_json(op) if isinstance(op, Mapping) else None,
            error=error_from_body(err) if isinstance(err, Mapping) else None,
            raw=dict(m),
        )


@dataclass(frozen=True)
class DeleteResult:
    """A delete's answer: one :class:`Deleted` per Computer, in order.

    A target refused as ``unavailable`` was not tried; sending the same
    delete again with ``request_id`` deletes it and answers the others as
    they were.
    """

    results: List[Deleted]
    request_id: str
    recovery: Optional[str] = None
    raw: Dict[str, Any] = field(default_factory=dict, repr=False, compare=False)

    @property
    def failed(self) -> List[Deleted]:
        return [r for r in self.results if r.error is not None]

    @classmethod
    def from_json(cls, m: Mapping[str, Any]) -> "DeleteResult":
        return cls(
            results=[Deleted.from_json(r) for r in m.get("results") or []],
            request_id=str(m.get("request_id", "")),
            recovery=_str(m, "recovery"),
            raw=dict(m),
        )


@dataclass(frozen=True)
class ExecResult:
    """A command run in a Computer: its combined standard output and error,
    and its exit status. A non-zero ``exit_code`` is the command's own
    result, not a refusal, so it is not raised."""

    output: bytes
    exit_code: int

    @property
    def ok(self) -> bool:
        return self.exit_code == 0

    @property
    def text(self) -> str:
        """``output`` decoded as UTF-8, undecodable bytes replaced."""
        return self.output.decode("utf-8", "replace")

    @classmethod
    def from_json(cls, m: Mapping[str, Any]) -> "ExecResult":
        return cls(
            output=base64.b64decode(m.get("output") or ""),
            exit_code=int(m.get("exit_code") or 0),
        )

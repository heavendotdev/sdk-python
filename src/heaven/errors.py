"""What goes wrong, as one exception with a code."""
from __future__ import annotations

from typing import Any, Dict, Mapping, Optional


class HeavenError(Exception):
    """A request that Heaven refused, or one that got no usable answer.

    Branch on ``code``. Show ``message``, whose wording can change. Heaven
    can add codes, so keep a default branch. Eight codes come from the SDK
    itself. ``no_answer`` means that no usable answer arrived.
    ``sandbox_failed`` and ``job_failed`` mean that a wait ended without the
    result it was for. ``cleanup_failed`` means that a sandbox at the end of
    its block, or something new that you did not get, could not be ended:
    ``sandbox``, ``job`` or ``idempotency_key`` says what can be left.
    ``stdin_closed`` means that a command takes no more input,
    ``stdin_offset`` that you have to say where yours goes, because the
    command may have input from elsewhere or your offset was wrong, and
    ``stdin_conflict`` that a write did not end, so the same data has to go
    first, or that another program writes too. ``output_repeated`` means that
    a stream was about to go backwards.

    Attributes:
        code: why it failed, such as ``"insufficient_credit"``.
        message: one or two sentences for a person.
        status: the HTTP status, or ``None`` when no answer arrived.
        field: the option or field that is wrong.
        permission: the permission that the key lacks.
        state: the state that ruled the request out.
        sandbox: the ID of a sandbox that was made, still exists and can cost
            money.
        run: the run to look at.
        job: the command to look at.
        limit: the limit that was hit.
        missing_micros: how much credit is missing, in millionths of a US dollar.
        retry_after_seconds: nothing is wrong with the request. The SDK sent
            it again after this wait, and it was still refused.
        idempotency_key: the key that the change was sent with. Send the same
            change with it again and it is never done twice.
        outcome_unknown: the change may or may not have been made, because an
            answer was lost or Heaven was restarting, also in a try before
            the last, or because Heaven says that it passed on an earlier
            one. ``code`` is still why the last try was refused. The same
            change with its ``idempotency_key`` finds out. If ``code`` is ``"outcome_unknown"`` too, the sandbox
            itself does not know, and the same key only gets the same answer.
            Look at the path then. Never just send the change with a new key.
        details: everything that Heaven said about the refusal, also fields
            that this version of the SDK does not know.
    """

    def __init__(self, message: str, *, code: str, status: Optional[int] = None, field: Optional[str] = None,
                 permission: Optional[str] = None, state: Optional[str] = None, run: Optional[str] = None,
                 job: Optional[str] = None, limit: Optional[int] = None, missing_micros: Optional[int] = None,
                 retry_after_seconds: Optional[int] = None, idempotency_key: Optional[str] = None,
                 outcome_unknown: bool = False, details: Optional[Mapping[str, Any]] = None) -> None:
        super().__init__(message)
        self.message = message
        self.code = code
        self.status = status
        self.field = field
        self.permission = permission
        self.state = state
        self.sandbox: Optional[str] = None
        self.run = run
        self.job = job
        self.limit = limit
        self.missing_micros = missing_micros
        self.retry_after_seconds = retry_after_seconds
        self.idempotency_key = idempotency_key
        self.outcome_unknown = outcome_unknown or code == "outcome_unknown"
        self.details: Dict[str, Any] = dict(details or {})

    @property
    def retryable(self) -> bool:
        """Whether the same request can succeed later. The SDK has already
        sent it again. Wait at least ``retry_after_seconds``, if that is
        set."""
        return self.code == "no_answer" or self.retry_after_seconds is not None

    def __repr__(self) -> str:
        return f"{type(self).__name__}(code={self.code!r}, message={self.message!r}, status={self.status!r})"

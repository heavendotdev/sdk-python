"""What goes wrong, as one exception with a code."""
from __future__ import annotations

from typing import Optional


class HeavenError(Exception):
    """A request that Heaven refused, or one that got no usable answer.

    Branch on ``code``. Show ``message``, whose wording can change. Heaven
    can add codes, so keep a default branch. Four codes come from the SDK
    itself. ``no_answer`` means that no usable answer arrived.
    ``sandbox_failed`` and ``job_failed`` mean that a wait ended without the
    result it was for. ``cleanup_failed`` means that a new sandbox did not
    start and could not be deleted.

    Attributes:
        code: why it failed, such as ``"insufficient_credit"``.
        message: one or two sentences for a person.
        status: the HTTP status, or ``None`` when no answer arrived.
        field: the option or field that is wrong.
        permission: the permission that the key lacks.
        state: the state that ruled the request out.
        run: the run to look at.
        job: the command to look at.
        limit: the limit that was hit.
        missing_micros: how much credit is missing, in millionths of a US dollar.
        retry_after_seconds: nothing is wrong with the request. The SDK sent
            it again after this wait, and it was still refused.
        idempotency_key: the key that the change was sent with. Send the same
            change with it again and it is never done twice.
    """

    def __init__(self, message: str, *, code: str, status: Optional[int] = None, field: Optional[str] = None,
                 permission: Optional[str] = None, state: Optional[str] = None, run: Optional[str] = None,
                 job: Optional[str] = None, limit: Optional[int] = None, missing_micros: Optional[int] = None,
                 retry_after_seconds: Optional[int] = None, idempotency_key: Optional[str] = None) -> None:
        super().__init__(message)
        self.message = message
        self.code = code
        self.status = status
        self.field = field
        self.permission = permission
        self.state = state
        self.run = run
        self.job = job
        self.limit = limit
        self.missing_micros = missing_micros
        self.retry_after_seconds = retry_after_seconds
        self.idempotency_key = idempotency_key

    def __repr__(self) -> str:
        return f"{type(self).__name__}(code={self.code!r}, message={self.message!r}, status={self.status!r})"

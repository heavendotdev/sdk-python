"""Heaven's refusals as exceptions.

Every refusal the API answers is ``{"version":1,"error":{kind, message, ...}}``
with an HTTP status per kind (docs/COMMANDS.md, "JSON contract and durable
requests"). The SDK raises one exception per kind, all subclasses of
:class:`HeavenError`, keeping every field the lobby sent. Branch on the class
or on ``kind``; show ``message``, whose wording can change.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Mapping, Optional, Type


@dataclass(frozen=True)
class ErrorAction:
    """The command a refusal's message tells the caller to run.

    ``command`` is the catalog's name (``"pool start"``) and ``line`` the
    command as the message quotes it (``"pool start web"``).
    """

    command: str
    line: str


class HeavenError(Exception):
    """A refusal or an uncertain outcome from Heaven.

    Attributes:
        kind: the error's category (``"not_found"``, ``"conflict"``, ...).
        message: the explanation for a person.
        status: the HTTP status, or ``None`` when no answer arrived.
        request_id: the change's request ID, when it has one. Sending the
            same change again with it answers the first attempt's outcome.
        operation_id: the operation to read before repeating the work.
        url: the page that fixes it (Stripe's or Billing, for
            ``payment_required``).
        action: the command the message suggests, as :class:`ErrorAction`.
        retry_after: seconds to wait before retrying (``rate_limited``,
            ``busy``, and ``over_capacity`` for a server with no room,
            which the SDK never sends again itself).
        heaven_request_id: the ``Heaven-Request-Id`` header, to quote to
            support. It is a request ID to retry with only when the command
            takes one.
        body: the decoded ``error`` object as sent, new fields included.
    """

    kind: str = "unknown"

    def __init__(
        self,
        message: str,
        *,
        kind: Optional[str] = None,
        status: Optional[int] = None,
        request_id: Optional[str] = None,
        operation_id: Optional[str] = None,
        url: Optional[str] = None,
        action: Optional[ErrorAction] = None,
        retry_after: Optional[int] = None,
        heaven_request_id: Optional[str] = None,
        body: Optional[Mapping[str, Any]] = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        if kind is not None:
            self.kind = kind
        self.status = status
        self.request_id = request_id
        self.operation_id = operation_id
        self.url = url
        self.action = action
        self.retry_after = retry_after
        self.heaven_request_id = heaven_request_id
        self.body: Dict[str, Any] = dict(body or {})

    def __str__(self) -> str:
        return f"{self.kind}: {self.message}"

    def __repr__(self) -> str:
        return f"{type(self).__name__}(kind={self.kind!r}, message={self.message!r}, status={self.status!r})"


class InvalidError(HeavenError):
    """``invalid`` (400): a wrong field, value, size or syntax."""

    kind = "invalid"


class UnauthenticatedError(HeavenError):
    """``unauthenticated`` (401): no credential, or one expired or revoked."""

    kind = "unauthenticated"


class DeniedError(HeavenError):
    """``denied`` (403): the credential may not do this."""

    kind = "denied"


class PaymentRequiredError(HeavenError):
    """``payment_required`` (402): ``url`` is the page that pays it."""

    kind = "payment_required"


class NotFoundError(HeavenError):
    """``not_found`` (404): nothing by that name that you may reach."""

    kind = "not_found"


class ConflictError(HeavenError):
    """``conflict`` (409): the state refuses it, or a request ID was reused
    for a different request."""

    kind = "conflict"


class OverCapacityError(HeavenError):
    """``over_capacity`` (409): the pool, its storage or its host is full."""

    kind = "over_capacity"


class BusyError(HeavenError):
    """``busy`` (429): not accepted, nothing changed; retry shortly."""

    kind = "busy"


class RateLimitedError(HeavenError):
    """``rate_limited`` (429): not accepted; retry after ``retry_after``."""

    kind = "rate_limited"


class UnavailableError(HeavenError):
    """``unavailable`` (503): refused before anything changed, for a reason
    that passes; send the same request again later."""

    kind = "unavailable"


class UnknownOutcomeError(HeavenError):
    """``unknown`` (503): the outcome is not established, which never means
    failed. For a change that takes a request ID, send it again with the
    same ``request_id``; otherwise check before repeating it.

    The SDK also raises it when a change's answer never arrived (the
    connection failed or timed out after the request may have been sent),
    with ``status`` ``None``.
    """

    kind = "unknown"


KINDS: Dict[str, Type[HeavenError]] = {
    cls.kind: cls
    for cls in (
        InvalidError,
        UnauthenticatedError,
        DeniedError,
        PaymentRequiredError,
        NotFoundError,
        ConflictError,
        OverCapacityError,
        BusyError,
        RateLimitedError,
        UnavailableError,
        UnknownOutcomeError,
    )
}


def error_from_body(
    error: Mapping[str, Any],
    *,
    status: Optional[int] = None,
    heaven_request_id: Optional[str] = None,
) -> HeavenError:
    """The exception for one ``error`` object, as the API or a per-target
    result carries it. A kind this SDK does not know is a plain
    :class:`HeavenError` with that kind."""
    kind = str(error.get("kind") or "unknown")
    action = error.get("action")
    retry_after = error.get("retry_after")
    project_errors = {"unauthorized": UnauthenticatedError, "forbidden": DeniedError,
                      "insufficient_credit": PaymentRequiredError}
    cls = KINDS.get(kind) or project_errors.get(kind, HeavenError)
    return cls(
        str(error.get("message") or kind),
        kind=kind,
        status=status,
        request_id=error.get("request_id"),
        operation_id=error.get("operation_id"),
        url=error.get("url"),
        action=ErrorAction(str(action.get("command", "")), str(action.get("line", "")))
        if isinstance(action, Mapping)
        else None,
        retry_after=int(retry_after) if isinstance(retry_after, (int, float)) else None,
        heaven_request_id=heaven_request_id,
        body=error,
    )

"""Heaven's Python SDK: a client for the HTTPS command API (docs/API.md).

    from heaven import Heaven

    client = Heaven()  # HEAVEN_API_KEY, and HEAVEN_DOMAIN or heaven.dev
    created = client.computers.create("blog", pool="web")
    client.operations.wait(created.operation)
    print(client.exec("blog", "uname -a").text)
"""
from ._version import __version__
from .client import Computers, Heaven, Operations, Response
from .errors import (
    BusyError,
    ConflictError,
    DeniedError,
    ErrorAction,
    HeavenError,
    InvalidError,
    NotFoundError,
    OverCapacityError,
    PaymentRequiredError,
    RateLimitedError,
    UnauthenticatedError,
    UnavailableError,
    UnknownOutcomeError,
)
from .files import DownloadCutError, Files, UploadResult
from .sandboxes import Sandbox, SandboxFailed, Sandboxes, SandboxJob, SandboxTimeout
from .stream import STREAM_TIMEOUT, ExecStream, ExecStreamError, OutputChunk
from .models import (
    Accepted,
    Computer,
    ComputerDetails,
    ComputerPage,
    Deleted,
    DeleteResult,
    ExecResult,
    Operation,
    OperationGroup,
)

__all__ = [
    "__version__",
    "Heaven",
    "Sandbox",
    "Sandboxes",
    "SandboxJob",
    "SandboxTimeout",
    "SandboxFailed",
    "Computers",
    "Operations",
    "Files",
    "Response",
    "Accepted",
    "Computer",
    "ComputerDetails",
    "ComputerPage",
    "Deleted",
    "DeleteResult",
    "ExecResult",
    "UploadResult",
    "DownloadCutError",
    "ExecStream",
    "ExecStreamError",
    "OutputChunk",
    "STREAM_TIMEOUT",
    "Operation",
    "OperationGroup",
    "ErrorAction",
    "HeavenError",
    "InvalidError",
    "UnauthenticatedError",
    "DeniedError",
    "PaymentRequiredError",
    "NotFoundError",
    "ConflictError",
    "OverCapacityError",
    "BusyError",
    "RateLimitedError",
    "UnavailableError",
    "UnknownOutcomeError",
]

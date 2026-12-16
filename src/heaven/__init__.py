"""Run code in Heaven Linux sandboxes for coding agents.

    from heaven import Heaven

    with Heaven().sandboxes.create(seconds=60) as box:
        job = box.exec("uname -s", wait=False)
        print(box.result(job.job).wait().text, end="")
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

"""Run code in Heaven Linux sandboxes for coding agents.

    from heaven import Heaven

    with Heaven().sandboxes.create() as box:
        print(box.exec("uname -s").stdout, end="")

In an event loop, ``AsyncHeaven`` does the same with ``await``.
"""
from ._version import __version__
from .async_client import AsyncHeaven
from .async_sandboxes import AsyncSandbox, AsyncSandboxes, AsyncSandboxJob
from .client import Heaven
from .errors import HeavenError
from .files import AsyncSandboxFiles, SandboxFile, SandboxFiles
from .jobs import AsyncSandboxJobs, SandboxJobs, SandboxJobSummary
from .sandboxes import (Sandbox, SandboxCopy, SandboxFailed, Sandboxes, SandboxJob, SandboxJobReference, SandboxOptions,
                        SandboxReason, SandboxTimeout)

# The public names. A type checker trusts this list in an installed package.
__all__ = [
    "AsyncHeaven",
    "AsyncSandbox",
    "AsyncSandboxFiles",
    "AsyncSandboxJob",
    "AsyncSandboxJobs",
    "AsyncSandboxes",
    "Heaven",
    "HeavenError",
    "Sandbox",
    "SandboxCopy",
    "SandboxFailed",
    "SandboxFile",
    "SandboxFiles",
    "SandboxJob",
    "SandboxJobReference",
    "SandboxJobSummary",
    "SandboxJobs",
    "SandboxOptions",
    "SandboxReason",
    "SandboxTimeout",
    "Sandboxes",
    "__version__",
]

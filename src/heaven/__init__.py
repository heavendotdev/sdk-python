"""Run code in Heaven Linux sandboxes for coding agents.

    from heaven import Heaven

    with Heaven().sandboxes.create() as box:
        print(box.exec("uname -s").stdout, end="")
"""
from ._version import __version__
from .client import Heaven
from .errors import HeavenError
from .sandboxes import Sandbox, SandboxCopy, SandboxFailed, Sandboxes, SandboxJob, SandboxReason, SandboxTimeout

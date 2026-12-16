"""Read the project sign-in saved by hvn auth login."""
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Tuple


def project_login() -> Tuple[str, str, str]:
    error = "Run hvn auth login or set HEAVEN_API_KEY."
    try:
        if os.name == "nt":
            config = Path(os.environ["LOCALAPPDATA"])
        else:
            config = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config")
        if not config.is_absolute():
            raise ValueError
        root = config / "heaven"
        try:
            host = (root / "hvn-host").read_text().strip()
        except FileNotFoundError:
            host = (root / "project-host").read_text().strip()
        if ".." in host or not re.fullmatch("[a-zA-Z0-9][a-zA-Z0-9.-]*(:[0-9]+)?", host):
            raise ValueError
        if os.environ.get("HEAVEN_DOMAIN") not in (None, "", host):
            error = "HEAVEN_DOMAIN differs from your hvn login. Run hvn auth login --host HOST."
            raise ValueError
        path = root / "sign-in" / (host + ".json")
        session = json.loads(path.read_text())
        token, sid = session["token"], session["id"]
        # Python 3.9 and 3.10 require exactly three or six fractional digits.
        expires = re.sub(r"\.([0-9]+)", lambda m: "." + m[1][:6].ljust(6, "0"), session["expires_at"])
        if not isinstance(sid, str) or not sid or not re.fullmatch("hcli_[A-Za-z0-9_-]+", token):
            raise ValueError
        if datetime.fromisoformat(expires.replace("Z", "+00:00")) <= datetime.now(timezone.utc):
            raise ValueError
        error = "Run hvn project use to select a project."
        choice = json.loads(path.with_suffix(".json.project").read_text())
        project = choice["project"]
        if choice["session"] != sid or not re.fullmatch("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}", project):
            raise ValueError
        if os.environ.get("HEAVEN_PROJECT_ID") not in (None, "", project):
            error = "HEAVEN_PROJECT_ID differs from the project selected with hvn project use."
            raise ValueError
        return "https://" + host, token, project
    except (OSError, ValueError, KeyError, TypeError, AttributeError, RuntimeError):
        # Never include the contents of a malformed sign-in in diagnostics.
        raise ValueError(error) from None

"""Create a Computer, run a command in it, and delete it.

    export HEAVEN_API_KEY=heaven1...
    python examples/legacy_computers.py my-first-box --pool web

Its key needs `create`, `operation view`, `exec` and `delete`. Without
`--pool` it uses your default pool. `--keep` leaves the Computer running.
"""
from __future__ import annotations

import argparse
import sys
from typing import Optional

from heaven import Heaven, HeavenError, UnknownOutcomeError


def main(client: Heaven, name: str, pool: Optional[str] = None, keep: bool = False) -> int:
    # One request ID for every attempt at this create: a retry after a
    # lost answer answers the first attempt instead of making a second.
    request_id = Heaven.new_request_id()
    try:
        created = client.computers.create(name, pool=pool, request_id=request_id)
    except UnknownOutcomeError:
        created = client.computers.create(name, pool=pool, request_id=request_id)
    print(f"Creating {created.name} ({created.ssh_dest}), operation {created.operation.id}")

    op = client.operations.wait(created.operation, timeout=300)
    if not op.ok:
        print(f"Create ended {op.state}: {op.message or 'still running'}", file=sys.stderr)
        return 1

    result = client.exec(name, "uname -a")
    print(f"exit {result.exit_code}: {result.text.strip()}")

    details = client.computers.get(name)
    print(f"{details.name} is {details.state} at {details.url}")

    if not keep:
        deleted = client.computers.delete(name)
        for r in deleted.results:
            print(f"Deleting {r.computer_name}: " + (r.error.message if r.error else r.operation.state if r.operation else ""))
    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("name", help="the new Computer's name")
    parser.add_argument("--pool", help="the pool to create it in")
    parser.add_argument("--keep", action="store_true", help="leave the Computer running")
    args = parser.parse_args()
    try:
        sys.exit(main(Heaven(), args.name, args.pool, args.keep))
    except HeavenError as e:
        hint = f" (run: {e.action.line})" if e.action else ""
        print(f"{e.kind}: {e.message}{hint}", file=sys.stderr)
        sys.exit(1)

"""Exercise one disposable sandbox on a named test deployment."""

import os
from uuid import uuid4

from heaven import Heaven


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def smoke(client):
    project = client.sandboxes
    account = project.project()
    check(account["selected"] == account["project"]["id"], "wrong project selected")
    operation = "smoke-" + uuid4().hex
    args = dict(name=operation, request_id=operation, seconds=60, wait=False)
    accepted = project.create(**args)
    try:
        repeated = project.create(**args)
        check(repeated.id == accepted.id and repeated.ticket == accepted.ticket, "create retry changed the target")
        box = project.ticket(accepted.ticket).wait()
        check(box.phase == "running" and box.id == accepted.id, "ticket did not reach running")
        check(project.connect(box.id).id == box.id, "reconnect changed sandbox")
        check(any(entry.id == box.id for entry in project.list()), "missing sandbox in project")
        payload = b"heaven\0\xff"
        path = "/tmp/heaven-sdk-smoke"
        check(box.write_file(path, payload) == len(payload), "short upload")
        check(box.read_file(path) == payload, "file differed after download")
        job = box.exec("printf smoke", wait=False)
        result = box.result(job.job).wait()
        check(result.exit_code == 0 and result.output == b"smoke", "command failed")
        logs = box.logs(job.job)
        check(logs["output"] == b"smoke" and logs["next"] == 5, "logs differed from result")
        check("available" in project.wallet(), "missing balance")
    finally:
        accepted.destroy()


if __name__ == "__main__":
    origin = os.environ["HEAVEN_TEST_ORIGIN"]
    smoke(Heaven(base_url=origin, api_key=os.environ["HEAVEN_API_KEY"]))
    print("Sandbox smoke passed and the test sandbox was destroyed.")

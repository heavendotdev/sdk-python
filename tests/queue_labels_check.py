"""Queue deadlines and fork labels through a real Heaven website, for a
test that runs it against a stand-in controller and checks what reached
the controller. Starts whose idempotency key begins with expire- end
queue_expired, the first reply to one beginning with lose- is lost, and
the first one beginning with old- meets a controller older than the
website."""
import os
import sys
import time
from unittest import mock

from heaven import Heaven, HeavenError, SandboxFailed


def check(condition: bool, message: str) -> None:
    if not condition:
        sys.exit("queue and labels check failed: " + message)


def main() -> None:
    api = Heaven(api_key=os.environ["HEAVEN_API_KEY"], base_url=os.environ["HEAVEN_TEST_ORIGIN"]).sandboxes
    seed = api.get(os.environ["HEAVEN_TEST_SEED"])
    check(seed.labels == {"team": "web", "run": "1"}, f"the original has labels {seed.labels}")

    made = api.create("made", queue_timeout_seconds=600, idempotency_key="made")
    check(made.state == "running", f"made is {made.state}")
    queued = api.create("queued", queue_timeout_seconds=90, wait=False, idempotency_key="queued")
    check(queued.state == "queued" and bool(queued.status.get("queue_expires_at")),
          f"queued is {queued.state} until {queued.status.get('queue_expires_at')}")
    check(api.create("plain", idempotency_key="plain").state == "running", "plain did not run")

    copied = seed.fork("copied", labels={"team": "web", "run": "2"}, queue_timeout_seconds=30, idempotency_key="copied")
    check(copied.labels == {"team": "web", "run": "2"}, f"copied has {copied.labels}")
    check(seed.fork("none", labels={}, idempotency_key="none").labels == {}, "labels={} gave labels")
    check(seed.fork("bare", idempotency_key="bare").labels == {}, "a fork without labels got some")
    check(seed.fork("inherit", labels=seed.labels, idempotency_key="inherit").labels == seed.labels,
          "a fork did not copy the labels it was given")

    # Heaven copies the original's labels as it accepts the fork, and labels
    # change them. The first answer to lose-copy is lost, and the original's
    # labels are edited before the repeat, which gets the same copy with the
    # labels it got first: its team is still web.
    check(seed.fork("copy-all", copy_labels=True, idempotency_key="copy-all").labels == {"team": "web", "run": "1"},
          "copy_labels did not copy the original's labels")
    changed = seed.fork("copy-changed", copy_labels=True, labels={"run": "", "stage": "review"},
                        idempotency_key="lose-copy")
    check(changed.labels == {"team": "web", "stage": "review"}, f"the repeated fork has the labels {changed.labels}")
    check(api.get(seed.id).labels == {"team": "api", "run": "9"}, "the original's labels were not edited meanwhile")

    check(seed.start(queue_timeout_seconds=45, idempotency_key="start").state == "running", "the start did not run")
    paused = api.get(os.environ["HEAVEN_TEST_PAUSED"])
    check(paused.resume(queue_timeout_seconds=86400, idempotency_key="resume").state == "running",
          "the resume did not run")

    # The website answers 503 for the lost reply, and the SDK asks again
    # with the same key.
    check(api.create("lost", queue_timeout_seconds=120, idempotency_key="lose-lost").state == "running",
          "the create after a lost reply did not run")

    # The website is ahead of its controller, which refuses the deadline.
    # The website answers 503 and asks for 30 seconds, and the SDK sends the
    # same request again, which the upgraded controller takes. The wait is
    # noted instead of slept.
    waits = []
    real = time.sleep

    def noted(seconds: float) -> None:
        if 25 <= seconds <= 40:
            waits.append(seconds)
        else:
            real(seconds)

    with mock.patch("time.sleep", noted):
        upgraded = api.create("upgraded", queue_timeout_seconds=60, idempotency_key="old-upgrade")
    check(upgraded.state == "running", "the create did not run once the controller was upgraded")
    check(len(waits) == 1 and waits[0] >= 30, f"the SDK did not wait as Heaven asked: {waits}")
    check([box.name for box in api.list() if box.name == "upgraded"] == ["upgraded"], "there is not one upgraded sandbox")

    # A create that waited too long fails and is not deleted. A start goes
    # back to its save.
    for call, state in ((lambda: api.create("late", queue_timeout_seconds=1, idempotency_key="expire-late"), "failed"),
                        (lambda: api.get(os.environ["HEAVEN_TEST_SPARE"]).start(
                            queue_timeout_seconds=5, idempotency_key="expire-start"), "stopped")):
        try:
            call()
            check(False, "a start that waited too long ran")
        except SandboxFailed as error:
            reason = error.handle.reason
            check(error.state == state and reason is not None and reason.code == "queue_expired",
                  f"{error.state} {reason}")

    # Out of range: refused before anything is sent, or by the website.
    for bad in (0, 86401):
        try:
            api.create("bad", queue_timeout_seconds=bad, idempotency_key=f"bad-{bad}")
            check(False, f"queue_timeout_seconds={bad} was taken")
        except (ValueError, HeavenError) as error:
            check("queue_timeout_seconds" in str(error) or getattr(error, "field", None) == "queue_timeout_seconds",
                  f"queue_timeout_seconds={bad}: {error}")
    print("Queue and labels check passed.")


if __name__ == "__main__":
    main()

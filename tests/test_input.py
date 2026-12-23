"""Input that a command gets while it runs."""
import base64
import pickle
import random
import threading
import unittest

from fake_heaven import DROP, HeavenTest, job, refusal, sandbox

from heaven import HeavenError, SandboxTimeout

PART = 512 * 1024


class Command:
    """The input of one command, as the sandbox keeps it. It skips what it
    has without a look, and a slow command takes only some of a part. Once it
    has ended, the answer repeats the offset that was asked about."""

    def __init__(self, take=lambda size: size, lose=lambda count: False, got=b""):
        self.got, self.closed, self.ended, self.take, self.lose = got, False, False, take, lose
        self.parts = []
        self.execs = 0

    def __call__(self, r):
        if r.path.endswith("/exec"):
            self.execs += 1
            return job("running")
        if r.path.endswith("/input"):
            part = r.json
            assert set(part) == {"offset", "data", "end"}, part
            data = base64.b64decode(part["data"], validate=True)
            assert len(data) <= PART
            self.parts.append((part["offset"], len(data), part["end"]))
            skip = len(self.got) - part["offset"]
            if not self.closed and skip >= 0:
                new = data[skip:]
                new = new[:self.take(len(new))]
                self.got += new
                self.closed = part["end"] and skip + len(new) >= len(data)
            if self.lose(len(self.parts)):
                return DROP
            return 200, {"sandbox": "s", "job": "j", "offset": part["offset"] if self.ended else len(self.got),
                         "closed": self.closed or self.ended}
        return job("running") if "/jobs/" in r.path else sandbox("running")


class InputTest(HeavenTest):
    def begin(self, command, **options):
        self.server = self.serve(answer=command)
        return self.server.client(**options).sandboxes.get("s").exec("cat", stdin_open=True, wait=False)

    def test_an_open_input_starts_the_command_once_and_never_waits_for_it(self):
        command = Command()
        started = self.begin(command)
        self.assertEqual(self.server.seen[1].json, {"command": "cat", "stdin_open": True})
        started.close_stdin()
        box = started.sandbox
        box.exec("cat", stdin_open=True, stdin_timeout_seconds=120, wait=False)
        self.assertEqual(self.server.seen[-1].json, {"command": "cat", "stdin_open": True, "stdin_timeout_seconds": 120})
        sent = len(self.server.seen)
        for options in ({}, {"wait": False, "stdin": "first"}, {"wait": False, "stdin": b""}, {"on_stdout": print}):
            with self.assertRaises(ValueError):
                box.exec("cat", stdin_open=True, **options)
        self.assertEqual(len(self.server.seen), sent)

    def test_an_older_sandbox_or_site_refuses_it_and_nothing_else_is_tried(self):
        for refused in (refusal(409, "sandbox_outdated"), refusal(400, "invalid_request", field="stdin_open")):
            server = self.serve(sandbox("running"), refused)
            with self.assertRaises(HeavenError) as raised:
                server.client().sandboxes.get("s").exec("cat", stdin_open=True, wait=False, idempotency_key="k")
            self.assertEqual((raised.exception.code, raised.exception.idempotency_key), (refused[1]["error"]["code"], "k"))
            self.assertEqual(len(server.seen), 2)

    def test_input_of_any_size_arrives_once_and_in_order_whatever_is_lost_and_however_slow_the_command_is(self):
        chance = random.Random(1)
        data = bytes(chance.getrandbits(8) for _ in range(PART * 2 + 12345))
        command = Command(take=lambda size: chance.randint(0, size), lose=lambda count: count % 3 == 0)
        started = self.begin(command)
        self.assertEqual(started.write_stdin("é"), 2)
        self.assertEqual(started.write_stdin(data), 2 + len(data))
        started.close_stdin()
        started.close_stdin()
        self.assertEqual((command.got == "é".encode() + data, command.closed, command.execs), (True, True, 1))
        # A command that is slow to read is not asked again at once.
        self.assertGreater(self.clock.now, 1000)
        self.assertEqual(command.parts[-1][1:], (0, True))

    def refused(self, call, code, offset):
        """``call`` is refused with this code and offset. Returns how many
        requests it sent."""
        sent = len(self.server.seen)
        with self.assertRaises(HeavenError) as raised:
            call()
        error = raised.exception
        self.assertEqual((error.code, error.job, error.details), (code, "j", {"offset": offset}))
        self.assertFalse(error.outcome_unknown)
        return len(self.server.seen) - sent

    def test_a_write_that_failed_goes_on_when_it_is_repeated_and_nothing_else_may_take_its_place(self):
        # The third part arrives, and its answer never does.
        lost = [True]
        command = Command(lose=lambda count: lost[0] and count > 2)
        started = self.begin(command, max_retries=1)
        self.assertEqual(started.write_stdin("ok"), 2)
        data = b"x" * PART + b"tail"
        with self.assertRaises(HeavenError) as raised:
            started.write_stdin(data)
        error = raised.exception
        self.assertEqual((error.code, error.job, error.outcome_unknown), ("no_answer", "j", True))
        self.assertIn("Send the same input again", error.message)
        # Other data would go missing, and an end would make a part look whole.
        # The offset is where the write began that is not known to have arrived.
        for other in (lambda: started.write_stdin(b"other"), lambda: started.write_stdin(data + b"!"), started.close_stdin):
            self.assertEqual(self.refused(other, "stdin_conflict", 2), 0)
        with self.assertRaises(ValueError):
            started.write_stdin("\ud83d")  # This never was data.
        lost[0] = False
        # To say that the program is still there resolves nothing.
        self.assertEqual((started.write_stdin(b""), started.stdin_offset()), (2 + len(data), 2 + len(data)))
        for other in (lambda: started.write_stdin(b"other"), started.close_stdin):
            self.assertEqual(self.refused(other, "stdin_conflict", 2), 0)
        self.assertEqual(started.write_stdin(data), 2 + len(data))
        self.assertEqual(started.write_stdin(b"!"), 3 + len(data))
        self.assertEqual((command.got, command.closed), (b"ok" + data + b"!", False))
        started.close_stdin()
        self.assertTrue(command.closed)

    def test_an_offset_settles_a_write_that_failed(self):
        for settle in (lambda started: started.write_stdin("cd!", offset=2), lambda started: started.write_stdin("!", offset=started.stdin_offset())):
            lost = [True]
            command = Command(lose=lambda count: lost[0] and count > 1)
            started = self.begin(command, max_retries=0)
            started.write_stdin("ab")
            with self.assertRaises(HeavenError):
                started.write_stdin("cd")
            lost[0] = False
            self.assertEqual(settle(started), 5)
            started.close_stdin()
            self.assertEqual((command.got, command.closed), (b"abcd!", True))

    def test_a_command_that_does_not_read_ends_only_the_wait(self):
        room = [2]

        def take(size):
            size, room[0] = min(size, room[0]), max(0, room[0] - size)
            return size

        command = Command(take=take)
        started = self.begin(command)
        with self.assertRaises(SandboxTimeout) as raised:
            started.write_stdin("abcd", timeout=5)
        self.assertIn("did not take all of the input", str(raised.exception))
        self.assertAlmostEqual(self.clock.now, 1005, places=3)
        self.assertFalse([r for r in self.server.seen if r.path.endswith("/cancel")])
        room[0] = 9
        # The handle in the error is the same command, at the same place.
        self.assertEqual(raised.exception.handle.write_stdin("abcd"), 4)
        self.assertEqual(command.got, b"abcd")

    def test_a_busy_sandbox_is_asked_until_it_takes_the_part(self):
        busy = [refusal(409, "sandbox_busy", retry_after_seconds=1)] * 500
        command = Command()
        started = self.begin(lambda r: busy.pop() if busy and r.path.endswith("/input") else command(r))
        self.assertEqual(started.write_stdin("a"), 1)
        self.assertEqual(command.got, b"a")
        # Without a time to come back, the command never ran.
        busy.append(refusal(409, "sandbox_busy"))
        with self.assertRaises(HeavenError) as raised:
            started.write_stdin("b")
        self.assertEqual((raised.exception.code, raised.exception.job), ("sandbox_busy", "j"))

    def test_a_command_that_takes_no_more_input_says_so_and_never_that_all_arrived(self):
        for ended in (False, True):
            command = Command()
            started = self.begin(command)
            started.write_stdin("all")
            command.closed, command.ended = not ended, ended
            for call in (lambda: started.write_stdin("more"), lambda: started.stdin_offset(),
                         lambda: started.sandbox.result("j").write_stdin("more"),
                         # The answer names the offset that was asked about.
                         lambda: started.sandbox.result("j").write_stdin("more", offset=3)):
                with self.assertRaises(HeavenError) as raised:
                    call()
                self.assertEqual((raised.exception.code, raised.exception.job), ("stdin_closed", "j"))
            started.close_stdin()

    def test_input_from_elsewhere_is_never_taken_for_ones_own(self):
        # An exec with the same key is the same command, which has input by now.
        command = Command(got=b"abc")
        server = self.serve(answer=command)
        box = server.client().sandboxes.get("s")
        for again in (lambda: box.exec("cat", stdin_open=True, wait=False, idempotency_key="j"), lambda: box.result("j"),
                      lambda: box._api.reattach({"sandbox": "s", "job": "j"})):
            found = again()
            for call in (lambda: found.write_stdin("d"), found.close_stdin):
                with self.assertRaises(HeavenError) as raised:
                    call()
                self.assertEqual((raised.exception.code, raised.exception.details), ("stdin_offset", {"offset": 3}))
            self.assertEqual((command.got, command.closed, found.stdin_offset()), (b"abc", False, 3))
        # Go on from there, or send the same again from the start.
        self.assertEqual(found.write_stdin("de", offset=found.stdin_offset()), 5)
        self.assertEqual(found.write_stdin("f"), 6)
        replay = box.result("j")
        self.assertEqual([replay.write_stdin("ab", offset=0), replay.write_stdin("cd")], [2, 4])
        with self.assertRaises(HeavenError) as raised:
            replay.close_stdin()  # it is not done with what the command has
        self.assertEqual((raised.exception.code, raised.exception.details), ("stdin_offset", {"offset": 6}))
        self.assertEqual(replay.write_stdin("efgh"), 8)
        self.assertEqual(command.got, b"abcdefgh")
        self.server = server
        for wrong in (7, 9):
            # It only asks where the input is, and leaves it open.
            self.assertEqual(self.refused(lambda: box.result("j").close_stdin(offset=wrong), "stdin_offset", 8), 2)
            self.assertFalse(command.closed or command.parts[-1][2])
        box.result("j").close_stdin(offset=8)
        self.assertEqual((command.closed, command.parts[-1]), (True, (8, 0, True)))
        with self.assertRaises(HeavenError) as raised:
            box.result("j").write_stdin("x", offset=20)
        self.assertEqual(raised.exception.code, "stdin_closed")

    def test_a_gap_and_another_writer_are_errors(self):
        command = Command()
        started = self.begin(command)
        started.write_stdin("abc")
        self.assertEqual(self.refused(lambda: started.write_stdin("x", offset=9), "stdin_offset", 3), 1)
        command.got += b"somebody else's"
        for _ in range(2):  # and it stays one until the caller decides
            self.assertEqual(self.refused(lambda: started.write_stdin("de"), "stdin_conflict", 18), 1)
            for other in (lambda: started.write_stdin("x"), started.close_stdin):
                self.assertEqual(self.refused(other, "stdin_conflict", 3), 0)
        self.assertEqual(started.write_stdin("de", offset=started.stdin_offset()), 20)
        started.close_stdin()
        self.assertEqual(command.got, b"abcsomebody else'sde")
        # An end after what the command has is at the wrong place too.
        command = Command()
        started = self.begin(command)
        started.write_stdin("abc")
        command.got = b"a"
        self.assertEqual(self.refused(started.close_stdin, "stdin_offset", 1), 1)
        self.assertFalse(command.closed)

    def test_a_keyed_exec_that_is_new_starts_at_the_beginning(self):
        command = Command()
        server = self.serve(answer=command)
        started = server.client().sandboxes.get("s").exec("cat", stdin_open=True, wait=False, idempotency_key="j")
        self.assertEqual(started.write_stdin("a"), 1)
        self.assertEqual(command.parts, [(0, 0, False), (0, 1, False)])

    def test_a_close_is_asked_for_with_growing_pauses_until_it_is_done(self):
        command = Command()
        busy = [5]

        def answer(r):
            if r.path.endswith("/input") and r.json["end"] and busy[0]:
                busy[0] -= 1
                return 200, {"sandbox": "s", "job": "j", "offset": len(command.got), "closed": False}
            return command(r)

        started = self.begin(answer)
        started.write_stdin("a")
        started.close_stdin()
        self.assertTrue(command.closed)
        times = [r.at for r in self.server.seen if r.path.endswith("/input") and r.json["end"]]
        self.assertEqual([b - a for a, b in zip(times, times[1:])], [0.25, 0.5, 1, 2, 2])
        command.closed, busy[0] = False, 10**6
        with self.assertRaisesRegex(SandboxTimeout, "not closed yet"):
            started.close_stdin(timeout=30)

    def test_a_command_whose_input_stopped_is_cancelled_whatever_its_exit_code_is(self):
        for code in (143, 0):
            server = self.serve(sandbox("running"), job("running"), job("cancelled", exit_code=code))
            ended = server.client().sandboxes.get("s").exec("cat", stdin_open=True, stdin_timeout_seconds=5, wait=False).wait()
            self.assertEqual((ended.state, ended.exit_code), ("cancelled", code))


class TurnTest(HeavenTest):
    def test_a_time_limit_also_covers_the_wait_for_another_write(self):
        arrived, release, command = threading.Event(), threading.Event(), Command()

        def answer(r):
            if r.path.endswith("/input"):
                arrived.set()
                release.wait(10)
            return command(r)

        started = self.serve(answer=answer).client().sandboxes.get("s").exec("cat", stdin_open=True, wait=False)
        ended = []

        def second():
            for call in (started.stdin_offset, started.close_stdin, lambda timeout: started.write_stdin("b", timeout=timeout)):
                try:
                    call(timeout=0.1)
                except SandboxTimeout as error:
                    ended.append(error.handle is started)

        threads = [threading.Thread(target=started.write_stdin, args=("a",)), threading.Thread(target=second)]
        threads[0].start()
        arrived.wait(10)
        threads[1].start()
        threads[1].join(3)
        in_time = list(ended)
        release.set()
        for thread in threads:
            thread.join(10)
        self.assertEqual(in_time, [True] * 3)
        # Neither of them left anything behind.
        self.assertEqual((command.got, started.write_stdin("b")), (b"a", 2))


class PickleTest(HeavenTest):
    def test_a_job_can_still_be_sent_to_another_process(self):
        server = self.serve(answer=Command())
        started = server.client().sandboxes.get("s").exec("cat", stdin_open=True, wait=False)
        started.write_stdin("ab")
        copy = pickle.loads(pickle.dumps(started))
        self.assertEqual((copy.id, copy.write_stdin("c")), ("j", 3))


if __name__ == "__main__":
    unittest.main()

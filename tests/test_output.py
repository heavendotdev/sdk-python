"""Output that is followed: nothing is missing without a word, and nothing
comes twice."""
import base64
import unittest

from fake_heaven import HeavenTest, job, sandbox

from heaven import HeavenError


def part(state, raw, after, total=0, **more):
    return job(state, encoding="base64", stdout=base64.b64encode(raw).decode(), next=str(after), stdout_bytes=total, **more)


class OutputTest(HeavenTest):
    def follow(self, *reads, after=None):
        """What a stream gives for these reads of the logs."""
        self.server = self.serve(sandbox("running"), job("running"), *reads)
        return self.server.client().sandboxes.get("s").exec("make", wait=False).stream(after)

    def test_a_loss_is_news_also_when_nothing_comes_with_it(self):
        lost = part("finished", b"", 9, 9, truncated=True)
        for reads in ([part("running", b"ab", 2, 2), lost],
                      # Heaven did not say so, but its own count does.
                      [part("running", b"ab", 2, 2), part("finished", b"", 2, 9)]):
            chunks = list(self.follow(*reads))
            self.assertEqual([(c.stdout_raw, c.truncated) for c in chunks], [(b"ab", False), (b"", True)])
        # Once is enough, and a read that is only idle is none.
        idle = part("running", b"", 7, 7, truncated=True)
        chunks = list(self.follow(part("running", b"a", 1, 1), idle, idle, part("finished", b"b", 8, 8), part("finished", b"", 8, 8)))
        self.assertEqual([(c.stdout_raw, c.truncated) for c in chunks], [(b"a", False), (b"", True), (b"b", False)])
        # A result that was followed says it too.
        server = self.serve(sandbox("running"), job("running"), part("running", b"ab", 2, 2), lost)
        live = []
        result = server.client().sandboxes.get("s").exec("make", on_stdout=live.append)
        self.assertEqual((result.stdout, result.truncated, live), ("ab", True, ["ab"]))

    def test_output_that_would_come_again_ends_the_stream(self):
        for after, back in ((None, 1), ("2", 1), ("2", 2)):
            reads = [] if after else [part("running", b"ab", 2, 2)]
            with self.assertRaises(HeavenError) as raised:
                for chunk in self.follow(*reads, part("running", b"b", back, 2), after=after):
                    self.assertEqual(chunk.stdout, "ab")
            self.assertEqual((raised.exception.code, raised.exception.job), ("output_repeated", "j"))
            self.assertEqual(len(self.server.seen), 3 + len(reads))

    def test_an_answer_from_before_does_not_move_the_stream_back(self):
        # Without output it is only late.
        chunks = list(self.follow(part("running", b"", 1, 1), part("finished", b"c", 3, 3), part("finished", b"", 3, 3), after="2"))
        self.assertEqual([c.stdout for c in chunks], ["c"])
        self.assertEqual([r.query["after"] for r in self.server.seen[2:]], ["2", "2", "3"])

    def test_an_empty_cursor_is_the_start(self):
        for after in (None, ""):
            self.assertEqual([c.stdout for c in self.follow(part("finished", b"a", 1, 1), after=after)], ["a"])
            self.assertNotIn("after", self.server.seen[2].query)
        server = self.serve(sandbox("running"), part("finished", b"a", 1, 1))
        self.assertEqual(server.client().sandboxes.get("s").logs("j", "").stdout, "a")
        self.assertEqual(server.seen[1].query, {})

    def test_two_programs_join_the_bytes_of_a_character_that_was_cut(self):
        whole = "né".encode()
        first = next(iter(self.follow(part("running", whole[:2], 2, 2))))
        self.assertEqual((first.stdout, first.stdout_raw), ("n", whole[:2]))
        saved = first.reference(after=first.next)
        server = self.serve(sandbox("running"), job("running"), part("finished", whole[2:], 3, 3), part("finished", b"", 3, 3))
        rest = [c.stdout_raw for c in server.client().sandboxes.reattach(saved).stream()]
        self.assertEqual((first.stdout_raw + b"".join(rest)).decode(), "né")

    def test_half_a_character_at_the_end_is_shown_as_such(self):
        chunks = list(self.follow(part("finished", b"a\xc3", 2, 2)))
        self.assertEqual([c.stdout for c in chunks], ["a\ufffd"])

    def test_a_chunk_that_only_says_that_output_is_missing_keeps_the_place(self):
        # Heaven could not reach the node, and answers with the end.
        lost = job("finished", next="9", stdout_bytes=9, truncated=True)
        for after in ("4", None):
            server = self.serve(sandbox("running"), job("running"), lost, lost, job("finished", stdout="rest", next="9", stdout_bytes=9))
            found = server.client().sandboxes.get("s").result("j")
            [chunk] = found.stream(after)
            self.assertEqual((chunk.truncated, chunk.stdout, chunk.next), (True, "", after or ""))
            self.assertEqual(found.sandbox.logs("j", after).next, after or "")
            # What was saved asks for the same output again.
            again = found.sandbox.logs("j", chunk.next)
            self.assertEqual((again.stdout, server.seen[-1].query.get("after")), ("rest", after))


if __name__ == "__main__":
    unittest.main()

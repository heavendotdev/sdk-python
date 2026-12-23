"""Fields that a start takes: a deadline for the queue, and a fork's labels."""
import unittest

from fake_heaven import DROP, HeavenTest, sandbox


class StartOptionsTest(HeavenTest):
    def sent(self, call, before="stopped"):
        """The body of the change that ``call`` makes."""
        server = self.serve(sandbox(before, labels={"run": "7", "team": "web"}), sandbox("running", sandbox="c"))
        api = server.client().sandboxes
        call(api, api.get("s"))
        return server.seen[1].json

    def test_a_queue_deadline_is_sent_only_when_it_is_set(self):
        for name, call, before in (
            ("create", lambda api, box, **o: api.create(**o), "running"),
            ("start", lambda api, box, **o: box.start(**o), "stopped"),
            ("resume", lambda api, box, **o: box.resume(**o), "paused"),
            ("fork", lambda api, box, **o: box.fork(**o), "stopped"),
        ):
            with self.subTest(name):
                self.assertEqual(self.sent(lambda api, box: call(api, box, queue_timeout_seconds=600), before)["queue_timeout_seconds"], 600)
                self.assertNotIn("queue_timeout_seconds", self.sent(lambda api, box: call(api, box), before))

    def test_a_fork_has_the_labels_it_is_given_and_none_without_them(self):
        def fork(**options):
            return self.sent(lambda api, box: box.fork("copy", **options))

        self.assertEqual(fork(), {"name": "copy", "source_run": "r"})
        self.assertEqual(fork(labels={})["labels"], {})
        self.assertEqual(fork(labels={"run": "8"})["labels"], {"run": "8"})
        # The parent's as this client read them.
        server = self.serve(sandbox("stopped", labels={"run": "7"}), sandbox("running", sandbox="c", labels={"run": "7"}))
        parent = server.client().sandboxes.get("s")
        child = parent.fork(labels=parent.labels)
        self.assertEqual((child.id, child.labels, parent.labels), ("c", {"run": "7"}, {"run": "7"}))
        self.assertEqual(server.seen[1].json["labels"], {"run": "7"})
        # A repeat with the same key sends the same labels.
        server = self.serve(sandbox("stopped"), sandbox("running", sandbox="c"), sandbox("running", sandbox="c"))
        box = server.client().sandboxes.get("s")
        box.fork(labels={"try": "1"}, idempotency_key="k")
        box.fork(labels={"try": "1"}, idempotency_key="k")
        self.assertEqual([(r.json["labels"], r.key) for r in server.seen[1:]], [({"try": "1"}, "k")] * 2)

    def test_heaven_copies_a_forks_labels_only_when_asked(self):
        def fork(**options):
            return self.sent(lambda api, box: box.fork("copy", **options))

        self.assertNotIn("copy_labels", fork())
        self.assertNotIn("copy_labels", fork(labels={}))
        self.assertNotIn("copy_labels", fork(copy_labels=False, labels={"run": "8"}))
        self.assertEqual(fork(copy_labels=True), {"name": "copy", "copy_labels": True, "source_run": "r"})
        self.assertEqual(fork(copy_labels=True, labels={"run": "8", "team": ""}),
                         {"name": "copy", "labels": {"run": "8", "team": ""}, "copy_labels": True, "source_run": "r"})

    def test_a_fork_that_copies_labels_is_sent_again_as_it_was_after_a_lost_answer(self):
        # Heaven made the copy, but its answer was lost. The repeat is the same
        # request, so Heaven answers with that copy and the labels it got then.
        child = sandbox("running", sandbox="c", labels={"run": "8"})
        server = self.serve(sandbox("stopped", labels={"run": "7", "team": "web"}), DROP, child, child)
        copy = server.client().sandboxes.get("s").fork("copy", copy_labels=True, labels={"run": "8", "team": ""})
        self.assertEqual((copy.id, copy.labels), ("c", {"run": "8"}))
        posts = [r for r in server.seen if r.method == "POST"]
        self.assertEqual(len(posts), 2)
        self.assertEqual(posts[0].body, posts[1].body)
        self.assertEqual(posts[0].key, posts[1].key)
        self.assertEqual(posts[0].json, {"name": "copy", "labels": {"run": "8", "team": ""}, "copy_labels": True, "source_run": "r"})


if __name__ == "__main__":
    unittest.main()

"""The labels that a fork takes."""
import unittest

from fake_heaven import HeavenTest, sandbox


class StartOptionsTest(HeavenTest):
    def sent(self, call):
        """The body of the change that ``call`` makes."""
        server = self.serve(sandbox("stopped", labels={"run": "7", "team": "web"}), sandbox("running", sandbox="c"))
        api = server.client().sandboxes
        call(api, api.get("s"))
        return server.seen[1].json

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


if __name__ == "__main__":
    unittest.main()

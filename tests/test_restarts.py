"""A restart from the inside and a node that stopped answering are reported,
and change nothing that the SDK does."""
import unittest

from fake_heaven import HeavenTest, sandbox

AT = "2026-12-22T14:02:05.000Z"
RESTARTED = {"code": "restarted_inside", "message": "It restarted from the inside, so the programs in it ended and "
                                                    "you need to start them again, but its files are kept."}
SILENT = {"code": "node_not_responding", "message": "The node it runs on does not answer, so Heaven is waiting for it "
                                                    "to confirm how long the sandbox ran, and charges that time once it does."}
HUNG = {"code": "not_responding", "message": "It does not respond."}


def listed(*boxes):
    return 200, {"sandboxes": [box[1] for box in boxes], "next_cursor": None}


class RestartTest(HeavenTest):
    def test_a_heaven_that_does_not_report_restarts_or_null_means_no_known_restart(self):
        old = sandbox("running")
        self.assertNotIn("restarted_at", old[1], "the stand-in answers as a Heaven from before restarts were reported")
        server = self.serve(old, listed(old), old, sandbox("running", restarted_at=None))
        api = server.client().sandboxes
        for box in [api.get("s"), *api.list(), api.get_run("r"), api.get("s")]:
            self.assertIsNone(box.restarted_at)
            self.assertEqual(box.state, "running")
        self.assertEqual(len(server.seen), 4)

    def test_a_restart_from_the_inside_is_read_on_the_sandbox_in_a_list_and_on_its_run_and_is_only_reported(self):
        box = sandbox("running", restarted_at=AT, reason=RESTARTED)
        server = self.serve(box, listed(box), box)
        api = server.client().sandboxes
        for read in [api.get("s"), *api.list(), api.get_run("r")]:
            self.assertEqual(read.state, "running")
            self.assertEqual(read.restarted_at, AT)
            self.assertEqual(read.status["restarted_at"], AT)
            self.assertEqual((read.reason.code, read.reason.message), (RESTARTED["code"], RESTARTED["message"]))
        self.assertEqual(len(server.seen), 3, "a read of a restarted sandbox sent something more")

    def test_a_run_that_ended_keeps_its_time_and_the_next_run_begins_without_one(self):
        server = self.serve(sandbox("stopped", restarted_at=AT), sandbox("starting", run="r2", restarted_at=None),
                            sandbox("running", run="r2", restarted_at=None))
        stopped = server.client().sandboxes.get("s")
        self.assertEqual(stopped.restarted_at, AT)
        started = stopped.start()
        self.assertEqual(started.state, "running")
        self.assertIsNone(started.restarted_at)
        self.assertEqual([(r.method, r.path) for r in server.seen],
                         [("GET", "/v2/sandboxes/s"), ("POST", "/v2/sandboxes/s/start"), ("GET", "/v2/runs/r2")])

    def test_an_old_heavens_restarted_inside_after_a_resume_is_no_restart(self):
        # Before restarts were reported, the code meant that a resume booted from the files.
        server = self.serve(sandbox("paused"), sandbox("running", reason=RESTARTED))
        box = server.client().sandboxes.get("s").resume()
        self.assertEqual((box.state, box.reason.code, box.restarted_at), ("running", "restarted_inside", None))

    def test_a_silent_node_is_not_a_hung_sandbox_and_waits_stops_and_deletes_go_on_as_always(self):
        # A start ends once it runs, also while its node is silent: nothing is sent again.
        server = self.serve(sandbox("stopped"), sandbox("starting", run="r2"), sandbox("running", run="r2", reason=SILENT))
        box = server.client().sandboxes.get("s").start()
        self.assertEqual((box.state, box.reason.code), ("running", "node_not_responding"))
        self.assertEqual([r.path for r in server.seen if r.method != "GET"], ["/v2/sandboxes/s/start"])

        # A stop waits for the node, and ends stopped.
        server = self.serve(sandbox("running", reason=SILENT), *[sandbox("stopping", reason=SILENT)] * 3, sandbox("stopped"))
        running = server.client().sandboxes.get("s")
        self.assertNotEqual(running.reason.code, HUNG["code"])
        self.assertEqual(running.stop().state, "stopped")
        self.assertEqual([r.path for r in server.seen if r.method != "GET"], ["/v2/sandboxes/s/stop"])

        # A delete too.
        server = self.serve(sandbox("deleting", reason=SILENT), sandbox("deleting", reason=SILENT), sandbox("deleted"))
        box = server.client().sandboxes.get("s")
        self.assertEqual(box.state, "deleting")
        self.assertEqual(box.delete().state, "deleted")
        self.assertEqual([(r.method, r.path) for r in server.seen if r.method != "GET"], [("DELETE", "/v2/sandboxes/s")])

        # A hung sandbox keeps its own code.
        self.assertEqual(self.serve(sandbox("running", reason=HUNG)).client().sandboxes.get("s").reason.code,
                         "not_responding")


if __name__ == "__main__":
    unittest.main()

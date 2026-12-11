"""Verify that replays use observed checks and votes and omit unsupported timelines."""
from pathlib import Path
import tempfile
import unittest

from visual import election_trace


class ElectionTraceTest(unittest.TestCase):
    def test_reported_winner_and_independent_timer_deadlines(self):
        events = [dict(event="fault_confirmed", ms=100, kind="pause", node=0),
                  dict(event="elected", ms=390, node="2")]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self.assertEqual(election_trace(root, events), [])
            (root/"visual-clock.ns").write_text("1000000")
            (root/"processes.log").write_text(
                "BATCHRAFT 11000000 1 check  291000000\n"
                "BATCHRAFT 12000000 2 check  341000000\n"
                "BATCHRAFT 90000000 1 contact 0 0\n"
                "BATCHRAFT 291000000 1 check  601000000\n"
                "BATCHRAFT 291010000 1 timeout  0\n"
                "BATCHRAFT 350000000 2 vote_yes 2 0\n"
                "BATCHRAFT 360000000 2 vote_yes 1 0\n"
                "BATCHRAFT 370000000 2 won  2\n")
            probes = election_trace(root, events)
            self.assertEqual([p["deadline"] for p in probes if "deadline" in p], [290, 340])
            self.assertEqual([p["peer"] for p in probes if p["event"] == "raft_vote_yes"], ["2", "1"])
            self.assertEqual(probes[-1]["votes"], 2)
            events[-1]["node"] = "1"
            self.assertEqual(election_trace(root, events), [])
            events[0]["kind"] = "worker"
            self.assertEqual(election_trace(root, events), [])

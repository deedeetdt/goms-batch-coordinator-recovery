import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from adaptive import choose
from adaptive_study import schedule


class PolicyTest(unittest.TestCase):
    def setUp(self):
        self.profile = {"600": {
            "A": dict(healthy_ms=[100], crash_ms=[600], recovery_ms=[500]),
            "B": dict(healthy_ms=[120], crash_ms=[300], recovery_ms=[200]),
            "C": dict(healthy_ms=[180], crash_ms=[450], recovery_ms=[350]),
        }}

    def test_risk_wait_and_deadline(self):
        for risk, wait, expected in [(0, 3, "A"), (.5, .1, "B"), (.5, 1, "C")]:
            decision = choose(self.profile, 600, risk, wait)
            self.assertEqual(decision["selected"], expected)
            self.assertEqual(decision["scores"]["C"]["score_ms"], 180 + risk * 270)
        self.assertEqual(choose(self.profile, 600, .5, .2)["selected"], "B")
        self.assertEqual(choose(self.profile, 600, .5, .2, .35)["selected"], "C")

    def test_unsupported_predictions(self):
        for rows, risk, wait in [(0, .5, 1), (600, -1, 1), (600, 2, 1), (600, .1, float("nan"))]:
            with self.assertRaises(ValueError):
                choose(self.profile, rows, risk, wait)

    def test_train_and_test_have_disjoint_inputs(self):
        plan = list(schedule())
        self.assertEqual(len(set(c["id"] for c in plan)), 180)
        train = {c["input_seed"] for c in plan if c["suite"].startswith("train")}
        test = {c["input_seed"] for c in plan if c["suite"].startswith("test")}
        self.assertTrue(train.isdisjoint(test))

    @unittest.skipUnless(os.getenv("BATCHLAB_BIN"), "requires the Go binary")
    def test_same_prelaunch_choice_before_early_and_late_faults(self):
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            profile = tmp/"profile.json"
            profile.write_text(json.dumps(self.profile))
            for task in (1, 8):
                out = tmp/str(task)
                cmd = [sys.executable, str(Path(__file__).with_name("run.py")), "one",
                       "--binary", os.environ["BATCHLAB_BIN"], "--out", str(out),
                       "--mode", "D", "--calibration", str(profile), "--risk", ".5",
                       "--restart-estimate", ".1", "--fault", "coord", "--after-tasks", str(task),
                       "--delay", ".05", "--visual", "--no-open"]
                result = subprocess.run(cmd, text=True, capture_output=True, timeout=45)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertEqual(json.loads(result.stdout)["decision"]["selected"], "B")
                self.assertIn('"policy":"D"', (out/"visual.html").read_text())

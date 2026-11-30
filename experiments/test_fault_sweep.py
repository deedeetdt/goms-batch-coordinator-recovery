import argparse
import unittest

from fault_sweep import supplement
from run import cases


class FaultSweepTest(unittest.TestCase):
    def test_fifty_distinct_faults_in_addition_to_all_controls(self):
        settings = argparse.Namespace(seed=77117, rows=600, input_seed=17, deadline=20,
                                      timeout_ms=200, second_timeout_ms=400)
        for profile in ("ab", "full"):
            original = cases(profile, "correctness", settings)
            extra = supplement(original, profile, settings)
            faults = [row for row in original + extra if row["fault"] != "none"]
            self.assertEqual(len(faults), 50)
            self.assertEqual(len({row["seed"] for row in faults}), 50)
            self.assertTrue(all(row["fault"] != "none" for row in extra))
            self.assertEqual(extra, supplement(original, profile, settings))

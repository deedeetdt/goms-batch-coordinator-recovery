"""Synthetic negative controls and optional end-to-end test against a built binary."""
import contextlib
import copy
import hashlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from audit import evaluate, executions, metrics, output_checks, write_json
from run import cases, summary
from supervisor import run_one


def args(**kw):
    return SimpleNamespace(**dict(dict(seed=19, input_seed=7, rows=120, deadline=15,
                                       timeout_ms=200, second_timeout_ms=400), **kw))


class AuditTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        (self.root/"reference").mkdir()
        state = dict(epoch=2, complete=True, job="job-1", request="r", spec="{}", history=[], winners={}, manifest={})
        for n in range(3):
            data = (f"{n}\n" if n else "").encode()
            part, attempt = str(n), f"a{n}"
            relative = f"objects/job-1/{part}/{attempt}/result.jsonl"
            path = self.root/relative
            path.parent.mkdir(parents=True)
            path.write_bytes(data)
            (self.root/"reference"/f"{part}.jsonl").write_bytes(data)
            obj = dict(path=relative, attempt=attempt, digest=hashlib.sha256(data).hexdigest())
            marker = dict(artifact=dict(obj, worker=f"w{n}", stage="bucket", job="job-1", part=n), bytes=len(data))
            write_json(path.parent/"complete.json", marker)
            state["winners"][part] = state["manifest"][part] = obj
            state["history"].append(dict(part=n, object=obj))
        self.state = state
        self.cfg = dict(mode="B", fault="none", request="r", job="job-1", spec="{}")
        self.trace = []
        for name in ["ready", "submit_start", "submitted", "task_start", "result_observed"]:
            self.add(name)
        self.add("client_retry", status=200, returned_job="job-1", returned_request="r")
        log = self.root/"workers"/"w0"/"executions.jsonl"
        log.parent.mkdir(parents=True)
        log.write_text(json.dumps(dict(job="job-1", stage="map", part=0, attempt="a0", epoch=1))+"\n")

    def add(self, name, **fields):
        e = dict(fields, event=name, seq=len(self.trace)+1, ms=len(self.trace)*10)
        self.trace.append(e)
        return e

    def audit(self):
        return evaluate(self.root, self.cfg, self.state, self.trace)

    def test_known_good_and_no_inferred_duplicate_from_replica_observations(self):
        self.add("applied", node=0, index=8, part=0)
        self.add("applied", node=1, index=8, part=0)
        self.assertEqual(self.audit(), ([], []))

    def test_duplicate_acceptance_with_matching_bytes(self):
        self.state["history"].append(copy.deepcopy(self.state["history"][0]))
        issues, _ = self.audit()
        self.assertTrue(any("one transition" in issue for issue in issues))

    def test_missing_manifest_and_incomplete_object(self):
        del self.state["manifest"]["1"]
        path = self.root/self.state["manifest"]["2"]["path"]
        (path.parent/"complete.json").unlink()
        issues = output_checks(self.root, self.state)
        self.assertTrue(any("partition coverage" in i for i in issues))
        self.assertTrue(any("completion descriptor" in i for i in issues))

    def test_reference_bytes_and_payload_digest_checked_separately(self):
        (self.root/"reference"/"1.jsonl").write_bytes(b"incorrect")
        path = self.root/self.state["manifest"]["2"]["path"]
        path.write_bytes(b"damaged")
        issues = output_checks(self.root, self.state)
        for needle in ["reference byte mismatch for 1", "object digest mismatch for 2"]:
            self.assertIn(needle, issues)

    def test_duplicate_job_and_missing_probe(self):
        self.trace[-1]["returned_job"] = "different-job"
        self.assertIn("retry failed to return original logical job", self.audit()[0])
        self.trace.pop()
        self.assertIn("no request deduplication response", self.audit()[1])

    def test_stale_worker_must_explicitly_reject_after_observation(self):
        self.cfg.update(fault="pause", mode="C")
        self.add("worker_observed", worker="w1", epoch=2)
        self.add("stale_execute", worker="w1", epoch=1, rejected=False)
        issues, missing = self.audit()
        self.assertIn("stale_execute was not explicitly rejected", issues)
        self.assertIn("missing former_result probe", missing)

    def test_no_majority_rejects_commit(self):
        self.cfg.update(fault="quorum", mode="C")
        self.add("gate_enter")
        self.add("local_before", winners={}, history=[])
        self.add("fault_confirmed")
        self.add("fresh_select", status=409, part=0, attempt="fresh")
        self.add("isolated_result", rejected=True)
        self.add("local_during", winners={"0":self.state["manifest"]["0"]}, history=[self.state["history"][0]])
        self.add("quorum_restore")
        self.assertIn("new selection acknowledged or applied without a majority", self.audit()[0])

    def test_incomplete_run_and_trace_gap(self):
        self.trace.pop(1)
        _, missing = evaluate(self.root, self.cfg, None, self.trace)
        self.assertIn("supervisor event sequence has gaps", missing)
        self.assertIn("no completed authoritative result", missing)


class MatrixTest(unittest.TestCase):
    def test_coverage(self):
        for profile, main_size in [("ab",140), ("full",170)]:
            for suite, size in [("main",main_size), ("sensitivity",20), ("correctness",50)]:
                rows = cases(profile, suite, args())
                self.assertEqual(len(rows), size)
                self.assertEqual(len({r["id"] for r in rows}), size)
                self.assertEqual(rows, cases(profile, suite, args()))
                if suite == "correctness":
                    self.assertEqual(len({r["seed"] for r in rows}), 50)
                    self.assertGreater(len({r["ordinal"] for r in rows}), 1)
                else:
                    self.assertEqual(len({r["input_seed"] for r in rows}), 1)

    def test_dispatch_is_not_execution(self):
        rows = []
        def add(name, tick, **kw):
            rows.append(dict(kw, event=name, seq=len(rows)+1, ms=tick))
        add("submit_start", 0)
        add("task_start", 1, stage="map", part=0, attempt="first")
        add("fault_sent", 10, kind="worker", worker="w0")
        add("fault_confirmed", 11)
        add("task_start", 19, stage="map", part=0, attempt="never-executed")
        add("worker_unavailable", 20, worker="w0")
        add("reconciled", 22)
        add("task_start", 25, stage="map", part=0, attempt="actual")
        add("task_done", 33, stage="map", part=0, attempt="actual")
        add("result_observed", 45)
        records = [dict(stage="map", part=0, attempt=a) for a in ("first","actual")]
        m = metrics(rows, records)
        for key, expected in dict(repeated_executions=1, repeated_dispatches=2, detection_ms=10,
                                  reconciliation_ms=2, recomputed_service_ms=8, total_ms=45).items():
            self.assertEqual(m[key], expected)
        self.assertIsNone(m["restart_or_election_ms"])
        self.assertIsNone(metrics([], [])["total_ms"])

    def test_means_are_not_substituted_for_medians_and_all_failures_count(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            plan = []
            for i, elapsed in enumerate([1, 3, 6, 36, None, None]):
                c = dict(id=f"r{i}", mode="B", fault="none" if i < 5 else "coord", delay=0, timeout_ms=200, suite="main")
                plan.append(c)
                run = root/c["id"]
                run.mkdir()
                write_json(run/"config.json", c)
                r = dict(c, status="pass" if elapsed else "inconclusive", completed=elapsed is not None,
                         violations=[], input_fingerprint="a", metrics={"total_ms":elapsed})
                write_json(run/"observation.json", r)
            write_json(root/"schedule-main.json", plan)
            with contextlib.redirect_stdout(io.StringIO()):
                summary(args(out=root))
            by_fault = {c["fault"]:c for c in json.loads((root/"summary.json").read_text())}
            complete = by_fault["none"]
            self.assertEqual((complete["total_ms_min"], complete["total_ms_median"], complete["total_ms_max"]),(1,4.5,36))
            self.assertEqual((complete["scheduled"],complete["total_ms_n"],complete["inconclusive"]),(5,4,1))
            self.assertIsNone(by_fault["coord"]["total_ms_median"])


@unittest.skipUnless(os.getenv("BATCHLAB_BIN"), "set BATCHLAB_BIN to exercise seven real-process scenarios")
class ProcessTest(unittest.TestCase):
    def test_failure_windows(self):
        binary = Path(os.environ["BATCHLAB_BIN"]).resolve()
        # The complete matrix also covers the cross-product of common worker faults and coordinator modes.
        with tempfile.TemporaryDirectory() as tmp:
            for m, fault in [("A","coord"),("B","worker"),("B","lost-ack"),("C","coord"),
                             ("C","lost-ack"),("C","pause"),("C","quorum")]:
                with self.subTest(mode=m, fault=fault):
                    root = Path(tmp)/f"{m}-{fault}"
                    cfg = dict(id=root.name, mode=m, fault=fault, delay=.05 if m in "AB" else 0,
                               rows=120, seed=17, input_seed=19, ordinal=1, timeout_ms=200, deadline_s=18)
                    observed = run_one(binary, root, cfg)
                    self.assertEqual(observed["status"], "pass", observed)
                    self.assertTrue(executions(root))


if __name__ == "__main__":
    unittest.main()

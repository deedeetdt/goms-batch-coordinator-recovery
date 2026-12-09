"""Fit on calibration seeds and score policies using a disjoint set of matched runs."""
import argparse
from collections import defaultdict
import json
from pathlib import Path
from statistics import mean
import tarfile

from adaptive import choose
from adaptive_study import DELAYS, SIZES, WINDOWS, schedule
from audit import write_json

RISKS = (0, .1, .5, 1)


def read_samples(archive):
    samples = defaultdict(list)
    inputs = {}
    with tarfile.open(archive) as tar:
        plan = json.load(tar.extractfile("comparison/schedule-adaptive.json"))
        if plan != list(schedule()):
            raise ValueError("archive differs from the predeclared schedule")
        for cfg in plan:
            result = json.load(tar.extractfile(f"comparison/{cfg['id']}/observation.json"))
            if result["status"] != "pass" or result["id"] != cfg["id"]:
                raise ValueError("need a complete, passing comparison: " + cfg["id"])
            identity = (cfg["rows"], cfg["input_seed"])
            digest = result["input_fingerprint"]
            if not digest or inputs.setdefault(identity, digest) != digest:
                raise ValueError("inconsistent input across paired jobs")
            split = cfg["suite"].split("-")[0]
            key = (split, cfg["rows"], cfg["mode"], cfg["after_tasks"], cfg["delay"])
            samples[key].append(result["metrics"])
    return samples


def fit(samples):
    profile = {}
    for rows in SIZES:
        group = profile[str(rows)] = {}
        for mode in "ABC":
            wait = DELAYS[0] if mode != "C" else 0
            healthy = samples["train", rows, mode, 0, 0]
            crashes = [r for task in WINDOWS for r in samples["train", rows, mode, task, wait]]
            group[mode] = dict(healthy_ms=[r["total_ms"] for r in healthy],
                               crash_ms=[round(r["total_ms"] - wait*1000, 3) for r in crashes],
                               recovery_ms=[round(r["fault_to_result_ms"] - wait*1000, 3) for r in crashes])
    return profile


def evaluate_policy(samples, profile):
    cases, timings = [], []
    for rows in SIZES:
        for delay in DELAYS:
            healthy, crash = {}, {}
            for mode in "ABC":
                healthy[mode] = mean(r["total_ms"] for r in samples["test", rows, mode, 0, 0])
                wait = 0 if mode == "C" else delay
                totals = []
                for task in WINDOWS:
                    runs = samples["test", rows, mode, task, wait]
                    totals.extend(r["total_ms"] for r in runs)
                    timings.append(dict(rows=rows, delay_s=delay, mode=mode, tasks=task,
                                        recovery_ms=mean(r["fault_to_result_ms"] for r in runs),
                                        repeated=mean(r["repeated_executions"] for r in runs),
                                        healthy_ms=healthy[mode]))
                crash[mode] = mean(totals)
            for risk in RISKS:
                costs = {m: (1-risk)*healthy[m] + risk*crash[m] for m in "ABC"}
                chosen = choose(profile, rows, risk, delay)["selected"]
                costs["D"] = costs[chosen]
                # Keep observed outcomes fixed, changing only what the policy knows.
                for name, estimate, probability in (("half_wait", delay/2, risk),
                                                    ("double_wait", delay*2, risk),
                                                    ("half_risk", delay, risk/2)):
                    mode = choose(profile, rows, probability, estimate)["selected"]
                    costs[name] = costs[mode]
                cases.append(dict(rows=rows, delay_s=delay, risk=risk, selected=chosen, costs_ms=costs))
    averages = {m: mean(case["costs_ms"][m] for case in cases) for m in cases[0]["costs_ms"]}
    return dict(mean_ms=averages, cases=cases, timings=timings)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    samples = read_samples(args.archive)
    profile = fit(samples)
    scores = evaluate_policy(samples, profile)
    args.out.mkdir(parents=True, exist_ok=True)
    write_json(args.out/"adaptive-profile.json", profile)
    write_json(args.out/"adaptive-results.json", scores)
    print(json.dumps(scores["mean_ms"], indent=2))

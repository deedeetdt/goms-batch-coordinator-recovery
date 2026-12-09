#!/usr/bin/env python3
"""Run one trace, a frozen serial matrix, offline audit, or a grouped summary."""
import argparse
import csv
import hashlib
import json
import platform
import random
import signal
import statistics
import sys
import time
from pathlib import Path

from audit import evaluate, executions, metrics, write_json
from supervisor import run_one

FAULTS = ("none", "worker", "coord", "lost-ack", "pause", "quorum")
DELAYS = (.5, 2, 5, 15, 30)


def cases(profile, suite, args):
    modes = list("ABC" if profile == "full" else "AB")
    conditions = []
    if suite == "main":
        conditions = [(m, f, 0) for m in modes for f in ("none", "worker")]
        conditions += [(m, "coord", d) for d in DELAYS for m in "AB"]
        if "C" in modes:
            conditions.append(("C", "coord", 0))
    elif suite == "sensitivity":
        conditions = [("B", "coord", 5), ("C", "coord", 0)] if profile == "full" else [(m, "coord", 5) for m in "AB"]
    else:
        for m in modes:
            conditions.extend((m, f, .5 if m in "AB" and f in ("coord", "lost-ack") else 0) for f in FAULTS
                              if f not in ("pause", "quorum") or m == "C" if f != "lost-ack" or m != "A")
    rng = random.Random(args.seed)
    schedule = []
    count = 10 if suite in ("main", "sensitivity") else 1 if suite == "smoke" else (50+len(conditions)-1)//len(conditions)
    for rep in range(count):
        block = conditions.copy()
        rng.shuffle(block)
        for m, fault, delay in block:
            if suite == "correctness" and len(schedule) == 50:
                break
            trial_seed = rng.randrange(1, 2**31) if suite == "correctness" else args.seed
            varied = random.Random(trial_seed)
            ordinal = varied.choice([1,2] if fault != "worker" else [1,2,3]) if suite == "correctness" else 1
            if suite == "correctness" and m in "AB" and fault in ("lost-ack", "coord"):
                delay = varied.choice([.05, .15, .5])
            rid = f"{suite}-{m}-{fault}-{float(delay):g}-r{rep+1:02d}"
            if suite == "correctness":
                rid += f"-s{trial_seed}"
            schedule.append(dict(id=rid, suite=suite, mode=m, fault=fault, delay=delay, ordinal=ordinal,
                                 timeout_ms=args.second_timeout_ms if suite=="sensitivity" else args.timeout_ms,
                                 seed=trial_seed, input_seed=trial_seed if suite=="correctness" else args.input_seed,
                                 rows=args.rows, deadline_s=args.deadline+delay))
    return schedule


def fingerprint(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1024*1024), b""):
            h.update(block)
    return h.hexdigest()


def metadata(binary):
    here = Path(__file__).resolve().parent
    return dict(binary_sha256=fingerprint(binary),
                runner_sha256={name:fingerprint(here/name) for name in ["run.py", "supervisor.py", "audit.py"]},
                system=platform.platform(), machine=platform.machine(), python=platform.python_version())


def matrix(args):
    scenario = cases(args.profile, args.suite, args)
    modes = args.only_modes.split(",") if args.only_modes else list("ABC")
    if any(m not in ("A","B","C") for m in modes):
        raise ValueError("unknown --only-modes value")
    scenario = [c for c in scenario if c["mode"] in modes]
    if args.dry_run:
        print(json.dumps(scenario, indent=2))
        return 0
    binary, out = args.binary.resolve(), args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    settings = metadata(binary)
    # Preserve frozen executable/runner identity across disjoint sub-campaigns.
    frozen = out/"environment.json"
    if frozen.exists() and json.loads(frozen.read_text()) != settings:
        raise ValueError("candidate or environment differs from existing campaign")
    write_json(frozen, settings)
    plan = out/f"schedule-{args.suite}-{args.profile}-{''.join(modes)}.json"
    if plan.exists() and json.loads(plan.read_text()) != scenario:
        raise ValueError("planned schedule differs from existing campaign")
    write_json(plan, scenario)
    bad = 0
    for i, c in enumerate(scenario, 1):
        root = out/c["id"]
        if root.exists():
            if not args.resume:
                raise ValueError(f"{root} already exists, pass --resume to reuse verified matching completed records")
            old = json.loads((root/"config.json").read_text())
            if any(old.get(k) != v for k,v in c.items()):
                raise ValueError(f"{root} uses different settings")
            result = json.loads((root/"observation.json").read_text())
        else:
            result = run_one(binary, root, c)
        print(f"{i}/{len(scenario)} {c['id']} {result['status']}", flush=True)
        bad += result["status"] != "pass"
    print(f"{len(scenario)} executed or reused, {bad} failed/inconclusive", flush=True)
    return int(bool(bad))


def summary(args):
    root = args.out
    planned = {}
    for plan in root.glob("schedule-*.json"):
        for row in json.loads(plan.read_text()):
            old = planned.get(row["id"])
            if old and old != row:
                raise ValueError("conflicting schedule ID: " + row["id"])
            planned[row["id"]] = row
    results = {}
    for path in sorted(root.glob("*/observation.json")):
        result = json.loads(path.read_text())
        ident = result["id"]
        if ident in results:
            raise ValueError("duplicate run ID: " + ident)
        results[ident] = result
        if ident not in planned:
            planned[ident] = json.loads((path.parent/"config.json").read_text())
    grouped = {}
    fingerprints = set()
    for ident, c in planned.items():
        key = (c.get("suite","one"), c["mode"], c["fault"], c["delay"], c["timeout_ms"])
        cell = grouped.setdefault(key, {"planned":0, "samples":[]})
        cell["planned"] += 1
        if ident in results:
            r = results[ident]
            cell["samples"].append(r)
            if key[0] in ("main","sensitivity") and r.get("input_fingerprint"):
                fingerprints.add(r["input_fingerprint"])
    if len(fingerprints)>1:
        raise ValueError("timing input specifications differ across planned comparison cells")
    lines = []
    for key, cell in sorted(grouped.items()):
        runs = cell["samples"]
        valid = [r for r in runs if r["status"] == "pass"]
        row = dict(zip(["suite","mode","fault","delay_s","timeout_ms"], key))
        row.update(scheduled=cell["planned"], executed=len(runs), completed=sum(r["completed"] for r in runs),
                   pass_count=len(valid), violation_runs=sum(r["status"]=="violation" for r in runs),
                   violation_count=sum(len(r["violations"]) for r in runs),
                   inconclusive=sum(r["status"]=="inconclusive" for r in runs))
        for k in metrics([]):
            values = [r["metrics"][k] for r in valid if r["metrics"].get(k) is not None]
            row.update({k+"_n":len(values), k+"_median":statistics.median(values) if values else None,
                        k+"_min":min(values) if values else None, k+"_max":max(values) if values else None})
        lines.append(row)
    write_json(root/"summary.json", lines)
    if lines:
        with (root/"summary.csv").open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=lines[0].keys())
            writer.writeheader()
            writer.writerows(lines)
    print(f"{len(lines)} groups from {len(results)} observed runs")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)
    for name in ["one", "matrix", "check", "summary"]:
        p = sub.add_parser(name)
        p.add_argument("--out", required=True, type=Path, help="run or campaign directory")
        if name not in ("one","matrix"):
            continue
        p.add_argument("--binary", required=True, type=Path)
        p.add_argument("--timeout-ms", type=int, default=200)
        p.add_argument("--rows", type=int, default=600)
        p.add_argument("--input-seed", type=int, default=17)
        p.add_argument("--seed", type=int, default=77117)
        p.add_argument("--deadline", type=float, default=20, help="base run deadline excluding configured restart delay")
        if name == "one":
            p.add_argument("--visual", action="store_true", help="open a live, step-by-step browser walkthrough")
            p.add_argument("--no-open", action="store_true", help="with --visual, print the page location without launching a browser")
            p.add_argument("--fault", choices=FAULTS, default="none")
            p.add_argument("--mode", choices=list("ABCD"), default="B")
            p.add_argument("--after-tasks", type=int, choices=range(1, 9),
                           help="kill the coordinator after this many completed tasks")
            p.add_argument("--risk", type=float, help="D: estimated chance of a coordinator crash per job")
            p.add_argument("--restart-estimate", type=float, help="D: forecast restart wait in seconds")
            p.add_argument("--recovery-target", type=float, help="D: penalize recovery beyond this many seconds")
            p.add_argument("--calibration", type=Path, help="D: use an alternate measured profile")
            p.add_argument("--delay", type=float, default=.5)
            p.add_argument("--ordinal", type=int, choices=[1,2,3], default=1)
        else:
            p.add_argument("--suite", choices=["smoke","main","sensitivity","correctness"], default="smoke")
            p.add_argument("--profile", choices=["ab","full"], default="full")
            p.add_argument("--only-modes")
            p.add_argument("--second-timeout-ms", type=int, default=400)
            p.add_argument("--dry-run", action="store_true")
            p.add_argument("--resume", action="store_true")
    args = parser.parse_args()
    if args.cmd == "one":
        decision = None
        if args.after_tasks is not None and (args.fault != "coord" or args.ordinal != 1):
            parser.error("--after-tasks requires --fault coord and replaces the selection ordinal")
        if args.mode == "D":
            from adaptive import DEFAULT_PROFILE, choose
            if args.fault not in ("none", "coord") or args.timeout_ms != 200:
                parser.error("D supports none or coord with the calibrated 200 ms timeout")
            if args.risk is None or args.restart_estimate is None:
                parser.error("D requires --risk and --restart-estimate")
            profile = json.loads((args.calibration or DEFAULT_PROFILE).read_text())
            decision = choose(profile, args.rows, args.risk, args.restart_estimate, args.recovery_target)
            args.mode = decision["selected"]
            print(f"D selected {args.mode} before launch", file=sys.stderr)
        elif any(v is not None for v in (args.risk, args.restart_estimate, args.recovery_target, args.calibration)):
            parser.error("adaptive options require --mode D")
        if args.fault in ("pause","quorum") and args.mode != "C" or args.fault == "lost-ack" and args.mode == "A":
            parser.error("fault incompatible with mode")
        if args.ordinal == 3 and args.fault in ("pause","coord","lost-ack","quorum"):
            parser.error("select a pre-completion ordinal of 1 or 2")
        if not 0 <= args.delay < float("inf"):
            parser.error("delay must be nonnegative")
        delay = args.delay if args.mode in "AB" and args.fault in ("coord","lost-ack") else 0
        binary = args.binary.resolve()
        c = dict(id=args.out.name, suite="one", mode=args.mode, fault=args.fault, delay=delay, ordinal=args.ordinal,
                 timeout_ms=args.timeout_ms, seed=args.seed, input_seed=args.input_seed, rows=args.rows,
                 deadline_s=args.deadline+delay)
        if args.after_tasks is not None:
            c["after_tasks"] = args.after_tasks
        if decision:
            c["decision"] = decision
        if args.no_open and not args.visual:
            parser.error("--no-open requires --visual")
        view = None
        if args.visual:
            from visual import VisualRun
            view = VisualRun(open_browser=not args.no_open)
        result = None
        try:
            result = run_one(binary, args.out, c, on_start=view.start if view else None)
        finally:
            if view:
                view.finish(result)
        write_json(args.out/"environment.json", metadata(binary))
        if decision:
            result["decision"] = decision
        print(json.dumps(result, indent=2))
        return int(result["status"] != "pass")
    if args.cmd == "matrix":
        return matrix(args)
    if args.cmd == "summary":
        return summary(args)
    root = args.out
    cfg = json.loads((root/"config.json").read_text())
    state = json.loads((root/"result.json").read_text()) if (root/"result.json").exists() else None
    trace = [json.loads(line) for line in (root/"events.jsonl").read_text().splitlines()]
    issues, missing = evaluate(root, cfg, state, trace)
    print(json.dumps(dict(violations=issues, missing=missing, metrics=metrics(trace, executions(root))), indent=2))
    return int(bool(issues or missing))


if __name__ == "__main__":
    def terminate(_num, _frame):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, terminate)
    try:
        sys.exit(main())
    except (ValueError, FileExistsError, FileNotFoundError) as err:
        sys.exit(str(err))

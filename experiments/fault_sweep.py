"""Run 50 distinct injected-fault schedules, retaining the original matched controls."""
import argparse
import json
from pathlib import Path

from run import cases, fingerprint, matrix, metadata
from audit import write_json
from supervisor import run_one


def supplement(original, profile, args):
    fault_count = sum(row["fault"] != "none" for row in original)
    used = {row["seed"] for row in original}
    extra = []
    seed = args.seed
    while fault_count + len(extra) < 50:
        seed += 1
        varied = argparse.Namespace(**vars(args))
        varied.seed = seed
        for row in cases(profile, "correctness", varied):
            if row["fault"] == "none" or row["seed"] in used:
                continue
            used.add(row["seed"])
            row["id"] = row["id"].replace("correctness-", "correctness-extra-", 1)
            extra.append(row)
            if fault_count + len(extra) == 50:
                break
    return extra


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--profile", choices=("full", "ab"), default="full")
    parser.add_argument("--seed", type=int, default=77117)
    parser.add_argument("--resume", action="store_true")
    parser.set_defaults(suite="correctness", timeout_ms=200, second_timeout_ms=400,
                        only_modes=None, dry_run=False, rows=600, input_seed=17, deadline=20)
    args = parser.parse_args()
    original = cases(args.profile, "correctness", args)
    extra = supplement(original, args.profile, args)
    # Freeze all additional conditions before observing their outcomes.
    root = args.out
    root.mkdir(parents=True, exist_ok=True)
    binary = args.binary.resolve()
    header = root / "environment.json"
    if header.exists() and json.loads(header.read_text()) != metadata(binary):
        raise ValueError("candidate or timing runner differs from the campaign")
    plan = root / f"schedule-correctness-extra-{args.profile}.json"
    driver = root / "fault-sweep-sha256.json"
    for file, expected in [(plan, extra), (driver, {"fault_sweep.py": fingerprint(Path(__file__))})]:
        if file.exists() and json.loads(file.read_text()) != expected:
            raise ValueError(f"existing {file.name} differs")
        write_json(file, expected)
    failed = matrix(args)
    for row in extra:
        run_dir = root / row["id"]
        if run_dir.exists():
            if not args.resume:
                raise ValueError(f"{run_dir} exists, use --resume for completed runs")
            cfg = json.loads((run_dir / "config.json").read_text())
            if any(cfg.get(k) != v for k, v in row.items()):
                raise ValueError(f"configuration differs in {run_dir}")
            result = json.loads((run_dir / "observation.json").read_text())
        else:
            result = run_one(binary, run_dir, row)
        print(row["id"], result["status"], flush=True)
        failed |= int(result["status"] != "pass")
    print(f"50 fault schedules plus {len(original) + len(extra) - 50} controls")
    return failed


if __name__ == "__main__":
    raise SystemExit(main())

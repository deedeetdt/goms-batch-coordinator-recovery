"""Collect matched A/B/C runs for pre-job policy calibration and held-out scoring."""
import argparse
import random
from pathlib import Path
from run import fingerprint, metadata, run_one, summary, write_json

SIZES = (600, 60000)
WINDOWS = (1, 4, 8)
DELAYS = (.1, 1.5)
REPEATS = 3


def schedule():
    rng = random.Random(50417)
    for split in ("train", "test"):
        for rep in range(REPEATS):
            seed = (100 if split == "train" else 200) + rep
            block = []
            for rows in SIZES:
                for window in (0, *WINDOWS):
                    suite = f"{split}-{rows}-after{window}"
                    for mode in "ABC":
                        delays = DELAYS if split == "test" else DELAYS[:1]
                        if not window or mode == "C":
                            delays = (0,)
                        for delay in delays:
                            ident = f"{suite}-{mode}-{delay}-r{rep+1}"
                            block.append(dict(id=ident, suite=suite, mode=mode, rows=rows,
                                              fault="coord" if window else "none", after_tasks=window,
                                              delay=delay, ordinal=1, timeout_ms=200, seed=seed,
                                              input_seed=seed, deadline_s=30+delay))
            rng.shuffle(block)
            yield from block


def collect(args):
    out = args.out.resolve()
    binary = args.binary.resolve()
    settings = metadata(binary)
    settings["study_sha256"] = fingerprint(Path(__file__))
    plan = list(schedule())
    out.mkdir(parents=True, exist_ok=False)
    write_json(out/"environment.json", settings)
    write_json(out/"schedule-adaptive.json", plan)
    failed = 0
    for i, cfg in enumerate(plan, 1):
        result = run_one(binary, out/cfg["id"], cfg)
        failed += result["status"] != "pass"
        print(i, cfg["id"], result["status"], result["error"] or "", flush=True)
    summary(args)
    if failed:
        raise SystemExit(f"{failed} unsuccessful runs, see the individual observations")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--binary", type=Path, required=True)
    collect(parser.parse_args())

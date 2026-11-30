"""Bundle a finished campaign and reproduce its audit from portable evidence."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "experiments"))
from audit import evaluate, executions, metrics


def read_json(file):
    return json.loads(file.read_text())


def schedule(root):
    planned = {}
    for file in sorted(root.glob("schedule-*.json")):
        for cfg in read_json(file):
            ident = cfg["id"]
            if ident in planned or Path(ident).name != ident or ident in ("", ".", ".."):
                raise ValueError(f"invalid or duplicate scheduled run {ident!r}")
            planned[ident] = cfg
    observed = {p.parent.name for p in root.glob("*/observation.json")}
    if not planned or set(planned) != observed:
        raise ValueError(f"schedule mismatch: {set(planned) ^ observed}")
    return planned


def members(root):
    files = {root / name for name in ("environment.json", "summary.csv", "summary.json")}
    files.update(root.glob("schedule-*.json"))
    files.update(root.glob("fault-sweep-sha256.json"))
    for ident in schedule(root):
        run = root / ident
        files.update(run / name for name in ("config.json", "events.jsonl", "observation.json"))
        files.update((run / "reference").glob("*.jsonl"))
        files.update((run / "workers").glob("*/executions.jsonl"))
        for optional in (run / "input/spec.json", run / "result.json"):
            if optional.is_file():
                files.add(optional)
        if (run / "result.json").is_file():
            state = read_json(run / "result.json")
            for obj in (state.get("manifest") or {}).values():
                selected = run / obj["path"]
                if not selected.resolve().is_relative_to((run / "objects").resolve()):
                    raise ValueError(f"invalid selected object for {ident}")
                files.update(item for item in (selected, selected.parent / "complete.json") if item.is_file())
    return sorted(files)


def bundle(root, archive):
    with tarfile.open(archive, "x:gz", compresslevel=5) as tar:
        for file in members(root):
            if file.is_symlink() or not file.is_file() or not file.resolve().is_relative_to(root.resolve()):
                raise ValueError(f"unexpected evidence path {file}")
            relative = Path("comparison") / file.relative_to(root)
            info = tarfile.TarInfo(relative.as_posix())
            info.size = file.stat().st_size
            with file.open("rb") as stream:
                tar.addfile(info, stream)


def verify(archive):
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        with tarfile.open(archive, "r:gz") as tar:
            for item in tar:
                destination = base / item.name
                if (not item.isfile() or Path(item.name).parts[:1] != ("comparison",)
                        or not destination.resolve().is_relative_to(base.resolve())):
                    raise ValueError(f"unexpected member {item.name!r}")
                destination.parent.mkdir(parents=True, exist_ok=True)
                with destination.open("xb") as target:
                    target.write(tar.extractfile(item).read())
        root = base / "comparison"
        totals = Counter()
        for ident, planned in schedule(root).items():
            run = root / ident
            cfg = read_json(run / "config.json")
            if any(cfg.get(key) != value for key, value in planned.items()):
                raise ValueError(f"configuration disagrees with plan for {ident}")
            recorded = read_json(run / "observation.json")
            trace = [json.loads(line) for line in (run / "events.jsonl").read_text().splitlines()]
            state = read_json(run / "result.json") if (run / "result.json").is_file() else None
            issues, missing = evaluate(run, cfg, state, trace)
            status = "violation" if issues else "inconclusive" if missing or recorded["error"] else "pass"
            if (any(recorded[k] != cfg[k] for k in ("id", "mode", "fault", "delay", "timeout_ms"))
                    or recorded["completed"] != bool(state and state.get("complete"))
                    or issues != recorded["violations"] or missing != recorded["missing"]
                    or status != recorded["status"] or metrics(trace, executions(run)) != recorded["metrics"]):
                raise ValueError(f"offline audit differs for {ident}")
            totals[cfg["suite"], status] += 1
        originals = {name: (root / name).read_bytes() for name in ("summary.csv", "summary.json")}
        subprocess.run([sys.executable, str(Path(__file__).resolve().parents[1] / "experiments/run.py"),
                        "summary", "--out", str(root)], check=True)
        if any((root / name).read_bytes() != data for name, data in originals.items()):
            raise ValueError("regenerated summary differs")
        for (suite, status), count in sorted(totals.items()):
            print(f"{suite} {status} {count}")
        print("Archive SHA-256", hashlib.sha256(archive.read_bytes()).hexdigest())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    make = commands.add_parser("bundle")
    make.add_argument("root", type=Path)
    make.add_argument("archive", type=Path)
    check = commands.add_parser("verify")
    check.add_argument("archive", type=Path)
    args = parser.parse_args()
    if args.command == "bundle":
        bundle(args.root, args.archive)
    else:
        verify(args.archive)

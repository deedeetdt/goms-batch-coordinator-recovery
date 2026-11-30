"""Remove one decision guard in a temporary copy and test the actual lost-reply path."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    project = Path(__file__).resolve().parents[1]
    root = args.out.resolve()
    if root.exists():
        parser.error("choose a new output directory")
    with tempfile.TemporaryDirectory() as tmp:
        source = Path(tmp)
        for name in ("cmd", "internal"):
            shutil.copytree(project / name, source / name)
        for name in ("go.mod", "go.sum"):
            shutil.copy(project / name, source / name)
        reducer = source / "internal/decision/decision.go"
        original = reducer.read_text()
        guard = "\t\tif _, selected := s.Winners[c.Part]; selected {\n\t\t\treturn s, false, nil\n\t\t}\n"
        if original.count(guard) != 1:
            raise ValueError("expected exactly one first-winner guard")
        reducer.write_text(original.replace(guard, ""))
        binary = source / "batchlab-mutant"
        subprocess.run(["go", "build", "-trimpath", "-buildvcs=false", "-o", str(binary), "./cmd/batchlab"],
                       cwd=source, check=True)
        command = [sys.executable, str(project / "experiments/run.py"), "one", "--binary", str(binary),
                   "--out", str(root), "--mode", "B", "--fault", "lost-ack", "--delay", "0.05"]
        result = subprocess.run(command)
    obs = json.loads((root / "observation.json").read_text())
    expected = "acceptance history must contain one transition per partition"
    state = json.loads((root / "result.json").read_text())
    if result.returncode != 1 or obs["violations"] != [expected] or obs["missing"] or not obs["completed"]:
        raise ValueError("expected completion with the duplicate-acceptance violation alone")
    evidence = dict(observation=obs, accepted_partitions=[entry["part"] for entry in state["history"]],
                    selected_output_matches_reference=all((root / obj["path"]).read_bytes() ==
                    (root / "reference" / f"{part}.jsonl").read_bytes() for part, obj in state["manifest"].items()),
                    original_reducer_sha256=hashlib.sha256(original.encode()).hexdigest(),
                    mutant_binary_sha256=json.loads((root / "environment.json").read_text())["binary_sha256"])
    if not evidence["selected_output_matches_reference"]:
        raise ValueError("this control requires equal output bytes")
    (root / "negative-control.json").write_text(json.dumps(evidence, indent=2, sort_keys=True) + "\n")
    print("Negative control detected duplicate acceptance with byte-identical final output.")


if __name__ == "__main__":
    main()

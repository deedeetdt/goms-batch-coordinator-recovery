"""Refresh the offline comparison from the archived coordinator-crash traces."""
import json
from pathlib import Path
import tarfile

ROOT = Path(__file__).resolve().parents[1]
DELAYS = ("0.5", "2", "5", "15", "30")


def read_run(archive, mode, delay, trial):
    name = f"comparison/main-{mode}-coord-{delay}-r{trial:02}"
    observation = json.load(archive.extractfile(name + "/observation.json"))
    if observation["status"] != "pass" or not observation["completed"]:
        raise ValueError(f"Expected an audited result for {name}")
    events = list(map(json.loads, archive.extractfile(name + "/events.jsonl")))
    fault = next(e for e in events if e["event"] == "fault_sent")
    before = [e for e in events if e["seq"] < fault["seq"] and e["event"] == "task_done"]
    run = {"tasks": []}
    for event in events:
        if event["seq"] <= fault["seq"]:
            continue
        elapsed = round(event["ms"] - fault["ms"], 3)
        kind = event["event"]
        if kind == "task_done":
            run["tasks"].append(elapsed)
        elif kind in ("ready", "restart_launch", "elected", "result_observed"):
            run[kind] = elapsed
        elif kind == "reconciled" and event.get("job"):
            run.setdefault("inventory", elapsed)
        if kind == "result_observed":
            break
    repeated = 7 if mode == "A" else 0
    metrics = observation["metrics"]
    if (len(before) != 7 or len(run["tasks"]) != 2 + repeated
            or metrics["recomputed_completed_tasks"] != repeated
            or run["result_observed"] != metrics["fault_to_result_ms"]
            or not 0 < run["ready"] <= run["inventory"] <= run["tasks"][0]):
        raise ValueError(f"Unexpected task history or timing for {name}")
    return run


def main():
    with tarfile.open(ROOT / "docs/evidence/comparison.tar.gz") as archive:
        series = {}
        for mode in "ABC":
            for delay in (("0",) if mode == "C" else DELAYS):
                series[mode + delay] = [read_run(archive, mode, delay, i) for i in range(1, 11)]
    page = ROOT / "docs/compare.html"
    start = '<script type="application/json" id="measurements">'
    source = page.read_text()
    prefix, suffix = source.split(start)
    _, tail = suffix.split("</script>", 1)
    data = json.dumps(series, separators=(",", ":"))
    page.write_text(prefix + start + data + "</script>" + tail)


if __name__ == "__main__":
    main()

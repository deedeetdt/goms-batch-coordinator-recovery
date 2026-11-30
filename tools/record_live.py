"""Record a live view of one upcoming trial as an asciinema v2 terminal recording."""
import argparse
import json
from pathlib import Path
import time


def record(run, output):
    if run.exists():
        raise ValueError("start the recorder before this trial's directory exists")
    trace = run / "events.jsonl"
    while not trace.exists():
        time.sleep(0.1)
    start = time.monotonic()
    with output.open("x") as cast, trace.open() as stream:
        header = dict(version=2, width=125, height=36, timestamp=int(time.time()),
                      title=f"Live batchlab trial: {run.name}", env={"TERM": "xterm-256color"})
        cast.write(json.dumps(header) + "\n")

        def display(text):
            cast.write(json.dumps([round(time.monotonic() - start, 6), "o", text + "\r\n"]) + "\n")
            cast.flush()

        display(run.name)
        display(" seq    supervisor ms   event                  observed details")
        while True:
            pos = stream.tell()
            line = stream.readline()
            if line.endswith("\n"):
                event = json.loads(line)
                details = " ".join(f"{key}={event[key]}" for key in (
                    "label", "process", "pid", "node", "epoch", "stage", "part", "worker",
                    "same", "rejected", "status", "returned_job") if key in event)
                display(f"{event['seq']:4}    {event['ms']:10.3f}   {event['event']:<22} {details}")
                continue
            stream.seek(pos)
            if not line and (run / "observation.json").exists():
                observation = json.loads((run / "observation.json").read_text())
                display(f"Offline audit: {observation['status']}; completed={observation['completed']}")
                return
            time.sleep(0.01)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("run", type=Path)
    cli.add_argument("cast", type=Path)
    args = cli.parse_args()
    record(args.run, args.cast)

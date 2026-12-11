"""A two-minute, offline closing demo for the batch coordinator presentation."""
import argparse
import json
from pathlib import Path
import subprocess
import textwrap

from adaptive import DEFAULT_PROFILE, choose


DOCS = Path(__file__).resolve().parents[1] / "docs"


def say(words):
    print(textwrap.fill(words, width=76), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rehearse", action="store_true",
                        help="print the whole script without opening windows or pausing")
    rehearse = parser.parse_args().rehearse
    scenes = [
        ("0:00–0:35  |  Compare A, B and C", "compare.html",
         "Click Reset, then Play. Point to the three rows.",
         "These three runs process the same kind of access log. Three workers parse "
         "the lines, count requests and errors per page, then group pages by error "
         "rate. Watch what happens when the coordinator stops. A starts the job "
         "over. B waits for a restart and reads its disk log. C already has two "
         "backups running."),
        ("0:35–1:00  |  Why B remembers", "evidence/wal-lost-reply.mp4",
         "Play the captioned clip. Point out the saved choice and the retry.",
         "Here the coordinator picks a file for one part of the output and saves "
         "that choice. Then it crashes before the sender hears back. The sender "
         "asks again. B finds the first answer on disk, so that part counts once."),
        ("1:00–1:30  |  How C takes over", "paused-leader-demo.html",
         "Click Watch election. Point to the two follower timers and the matching log.",
         "Here I pause the leader. The two followers stop hearing from it. One "
         "times out, asks for a vote, and wins with two votes including its own. "
         "The new leader already has the committed decisions and can continue "
         "while the old leader is still down."),
    ]
    profile = json.loads(DEFAULT_PROFILE.read_text())
    for _, filename, _, _ in scenes:
        if not (DOCS / filename).is_file():
            parser.exit(1, f"Missing recording: {DOCS / filename}\n")
    for heading, filename, cue, words in scenes:
        print(f"\n{heading}\n{cue}", flush=True)
        say(words)
        if not rehearse:
            input("Press Return to show this recording. ")
            subprocess.run(["open", str(DOCS / filename)], check=True)
            input("After showing it, return to Terminal and press Return. ")

    print("\n1:30–2:00  |  Let D choose for the same 600-record job", flush=True)
    say("I give D a 50% chance of a coordinator crash. For each method it "
        "averages the predicted healthy and crash times with equal weight. "
        "Watch what changes when I change only the expected restart wait.")
    print("\nRestart wait      A         B         C       D picks")
    for wait in (0.1, 1.5):
        decision = choose(profile, rows=600, risk=0.5, restart_s=wait)
        times = [decision["scores"][mode]["expected_ms"] for mode in "ABC"]
        print(f"{wait:>6.1f} s   " + "".join(f"{ms:>7.0f} ms" for ms in times)
              + f"       {decision['selected']}")
    say("With a quick restart, B has the lowest expected time. With a longer "
        "wait, C does. Across the 16 scenarios in my study, making that choice "
        "before launch reduced average job time by 18.3% compared with always using B.")


if __name__ == "__main__":
    main()

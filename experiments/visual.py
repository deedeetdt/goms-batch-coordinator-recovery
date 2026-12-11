"""Publish a local browser walkthrough from a single trial's recorded events."""
import json
from pathlib import Path
import sys
import threading
import webbrowser



def election_trace(root, events):
    """Extract selected Raft probes, retaining the runner's original event numbers."""
    anchor, log = root/"visual-clock.ns", root/"processes.log"
    fault = next((e for e in events if e["event"] == "fault_confirmed"), None)
    if not fault or fault.get("kind") not in ("pause", "coord", "lost-ack") or not anchor.exists() or not log.exists():
        return []
    elected = next((e for e in events if e["event"] == "elected" and e["ms"] > fault["ms"]), None)
    if not elected:
        return []
    origin = int(anchor.read_text())

    def milliseconds(ns):
        return round((int(ns) - origin) / 1_000_000, 3)

    records = []
    for line in log.read_text(errors="replace").splitlines():
        if not line.startswith("BATCHRAFT "):
            continue
        _, stamp, node, kind, peer, value = line.split(" ")
        entry = dict(ms=milliseconds(stamp), node=node, event="raft_"+kind)
        if peer:
            entry["peer"] = peer
        if kind == "check":
            entry["deadline"] = milliseconds(value)
        if kind == "won":
            entry["votes"] = int(value)
        if kind == "contact":
            entry["entries"] = int(value)
        records.append(entry)
    records.sort(key=lambda e: e["ms"])
    old = str(fault["node"])
    followers = {"0", "1", "2"} - {old}
    before = [e for e in records if e["ms"] <= fault["ms"] and e["node"] in followers]
    # Retain one empty AppendEntries per follower and its most recent timer before the pause.
    selected = []
    for node in sorted(followers):
        local = [e for e in before if e["node"] == node]
        checks = [e for e in local if e["event"] == "raft_check"]
        if not checks:
            return []
        selected.extend(checks[-2:])
        beats = [e for e in local if e["event"] == "raft_contact" and e["peer"] == old and e["entries"] == 0]
        if beats:
            selected.append(beats[-1])
    during = [e for e in records if fault["ms"] < e["ms"] <= elected["ms"] and e["node"] in followers]
    if not any(e["event"] == "raft_won" and e["node"] == str(elected["node"]) for e in during):
        return []
    # runFollower arms a new check immediately before testing for timeout.
    # On transition to candidate that newly scheduled timer is discarded.
    for i, e in enumerate(during):
        if e["event"] == "raft_check":
            following = next((x for x in during[i+1:] if x["node"] == e["node"]), None)
            if following and following["event"] == "raft_timeout":
                continue
        if e["event"] == "raft_contact" and any(x["event"] == "raft_contact" and x["node"] == e["node"]
                                                and x["peer"] == e["peer"] for x in during[:i]):
            continue
        selected.append(e)
    return sorted(selected, key=lambda e: e["ms"])


class VisualRun:
    def __init__(self, open_browser):
        self.open_browser = open_browser
        self.stop = threading.Event()
        self.thread = None
        self.events = []
        self.template = Path(__file__).with_name("visual.html").read_text(encoding="utf-8")

    def start(self, root, cfg):
        # Called after run_one has successfully claimed a fresh directory.
        self.root = root
        self.cfg = {k: cfg[k] for k in ("mode", "fault", "delay")}
        self.page = root / "visual.html"
        if "decision" in cfg:
            self.cfg["decision"] = cfg["decision"]
        self.publish()
        self.page.write_text(self.template, encoding="utf-8")
        print(f"Visual walkthrough: {self.page.as_uri()}", file=sys.stderr, flush=True)
        self.thread = threading.Thread(target=self.watch, name="visual-trace")
        self.thread.start()
        if self.open_browser:
            try:
                webbrowser.open(self.page.as_uri(), new=2)
            except (OSError, webbrowser.Error):
                pass  # The printed address also works without a browser launcher.

    def publish(self, result=None, finished=False):
        addresses = self.root / "addresses.json"
        try:
            workers = json.loads(addresses.read_text())["workers"]
        except (FileNotFoundError, json.JSONDecodeError):
            workers = []
        data = dict(config=self.cfg, events=self.events, workers=workers,
                    finished=finished, result=result)
        if finished and self.cfg["mode"] == "C":
            data["raft"] = election_trace(self.root, self.events)
        payload = json.dumps(data, ensure_ascii=True, separators=(",", ":")).replace("<", r"\u003c")
        script = f"window.updateTrial({payload});"
        temp = self.root / ".visual-data.tmp"
        temp.write_text(script, encoding="utf-8")
        temp.replace(self.root / "visual-data.js")
        if finished:
            # The finished page travels alone. An already-open page receives the same final update.
            html = self.template.replace("/* EMBEDDED_TRIAL */", script)
            temp.write_text(html, encoding="utf-8")
            temp.replace(self.page)

    def watch(self):
        path = self.root / "events.jsonl"
        while not path.exists():
            if self.stop.wait(.03):
                if not path.exists():
                    return
        with path.open(encoding="utf-8") as stream:
            while True:
                stopping = self.stop.is_set()
                changed = False
                while True:
                    pos = stream.tell()
                    line = stream.readline()
                    if not line.endswith("\n"):
                        stream.seek(pos)
                        break
                    self.events.append(json.loads(line))
                    changed = True
                if changed and not stopping:
                    self.publish()
                if stopping:
                    return
                self.stop.wait(.06)

    def finish(self, result):
        if self.thread is None:
            return
        self.stop.set()
        self.thread.join()
        self.publish(result, finished=True)

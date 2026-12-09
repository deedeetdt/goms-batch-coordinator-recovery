"""Publish a local browser walkthrough from a single trial's recorded events."""
import json
from pathlib import Path
import sys
import threading
import webbrowser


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

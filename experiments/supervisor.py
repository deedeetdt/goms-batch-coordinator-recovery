"""Real processes and synchronous, event-triggered faults on the loopback interface."""
import contextlib
import hashlib
import json
import os
import signal
import socket
import subprocess
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from audit import evaluate, executions, metrics, write_json


def rpc(addr, route, body=None, timeout=3):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request("http://" + addr + route, data=data, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            status, data = response.status, response.read()
    except urllib.error.HTTPError as err:
        with err:
            status, data = err.code, err.read()
    except (OSError, TimeoutError, ValueError) as err:
        return 0, str(err)
    try:
        value = json.loads(data)
    except (ValueError, UnicodeError):
        value = data.decode(errors="replace")
    return status, value


class Trace:
    def __init__(self, root):
        self.started = time.monotonic()
        self.wall_ns = time.time_ns()
        self.stream = (root / "events.jsonl").open("w", buffering=1)
        self.events = []
        self.cv = threading.Condition()
        self.gates = []
        self.closed = False
        tracer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                if self.path != "/event":
                    self.send_error(404)
                    return
                event = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                name = event.pop("event")
                tracer.receive(name, event)
                with contextlib.suppress(OSError):
                    self.send_response(200)
                    self.end_headers()
                    self.wfile.write(b"{}")

            def log_message(self, *_):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = "http://127.0.0.1:%d/event" % self.server.server_port
        self.thread = threading.Thread(target=self.server.serve_forever, args=(0.02,), daemon=True)
        self.thread.start()

    def add(self, name, **fields):
        with self.cv:
            if self.closed:
                return {}
            event = dict(fields, seq=len(self.events) + 1, ms=round(1000*(time.monotonic()-self.started), 3), event=name)
            self.events.append(event)
            self.stream.write(json.dumps(event, separators=(",", ":")) + "\n")
            self.cv.notify_all()
            return event

    def gate(self, label, event, nth=1, pred=lambda e: True):
        gate = dict(label=label, event=event, remaining=nth, pred=pred, held=None, release=threading.Event())
        with self.cv:
            self.gates.append(gate)
        return gate

    def receive(self, name, fields):
        wait = None
        with self.cv:
            e = self.add(name, **fields)
            if self.closed:
                return
            for g in self.gates:
                if g["remaining"] > 0 and name == g["event"] and g["pred"](e):
                    g["remaining"] -= 1
                    if g["remaining"] == 0:
                        g["held"] = e
                        self.add("gate_enter", label=g["label"], source=e["seq"])
                        wait = g["release"]
                        break
        if wait:
            wait.wait()

    def wait(self, pred, deadline, description):
        with self.cv:
            while True:
                value = pred()
                if value:
                    return value
                remain = deadline - time.monotonic()
                if remain <= 0:
                    raise TimeoutError(description)
                self.cv.wait(min(remain, .2))

    def close(self):
        with self.cv:
            self.closed = True
            for g in self.gates:
                g["release"].set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()
        self.stream.close()


def free_addresses(n):
    with contextlib.ExitStack() as stack:
        socks = [stack.enter_context(socket.socket()) for _ in range(n)]
        for sock in socks:
            sock.bind(("127.0.0.1", 0))
        return ["127.0.0.1:%d" % sock.getsockname()[1] for sock in socks]


class Run:
    def __init__(self, binary, root, cfg, trace):
        self.binary, self.root, self.cfg, self.t = binary, root, cfg, trace
        self.deadline = time.monotonic() + cfg["deadline_s"]
        addrs = free_addresses(9)
        self.workers, self.coordinators, self.raft = addrs[:3], addrs[3:6], addrs[6:]
        self.procs = {}
        self.leader = None
        self.generation = 1
        self.threadpool = ThreadPoolExecutor(max_workers=1)

    def cap(self, seconds):
        return min(self.deadline, time.monotonic()+seconds)

    def launch(self, key, args):
        path = self.root / "processes.log"
        with path.open("ab") as log:
            proc = subprocess.Popen([self.binary] + args, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
        self.procs[key] = proc
        self.t.add("process_start", process=key, pid=proc.pid)

    def start_coord(self, i):
        c = self.cfg
        self.launch("c%d" % i, ["coordinator", "--root", str(self.root), "--id", str(i), "--addr", self.coordinators[i],
                    "--workers", ",".join(self.workers), "--mode", c["mode"], "--raft-peers", ",".join(self.raft),
                    "--generation", str(self.generation), "--timeout-ms", str(c["timeout_ms"]), "--events", self.t.url])

    def health(self, key, addr):
        while time.monotonic() < self.cap_deadline:
            proc = self.procs[key]
            if proc.poll() is not None:
                raise RuntimeError(f"{key} exited at startup ({proc.returncode}), see processes.log")
            if rpc(addr, "/health", timeout=.3)[0] == 200:
                return
            time.sleep(.015)
        raise TimeoutError("health " + key)

    def ready(self, after=0, other=None):
        event = self.t.wait(lambda: next((e for e in self.t.events if e["seq"] > after and e["event"] == "ready"
                           and (other is None or int(e["node"]) != other)), None), self.cap(12), "waiting for ready")
        self.leader = int(event["node"])
        until = self.cap(8)
        while time.monotonic() < until:
            status, st = self.api("/result", timeout=1)
            if status == 200 and st.get("epoch") == event["epoch"]:
                return event
            time.sleep(.01)
        raise TimeoutError("elected coordinator did not serve an authoritative state")

    def api(self, path, body=None, node=None, timeout=3):
        return rpc(self.coordinators[self.leader if node is None else node], path, body, timeout)

    def submit(self, retry=False):
        c = self.cfg
        job = c["job"] + ("-g2" if c["mode"] == "A" and self.generation > 1 else "")
        if retry:
            job = c["job"] + "-alternative"
        req = dict(request=c["request"], job=job, spec=c["spec"])
        self.t.add("retry_start" if retry else "submit_start", job=job, request=c["request"])
        status, state = self.api("/submit", req)
        self.t.add("client_retry" if retry else "submitted", status=status, proposed=job,
                   returned_job=state.get("job") if isinstance(state, dict) else None,
                   returned_request=state.get("request") if isinstance(state, dict) else None)
        if status != 200:
            raise RuntimeError(f"submit returned {status}: {str(state)[:160]}")

    def hit(self, g):
        return self.t.wait(lambda: g["held"], self.cap(12), "waiting for gate " + g["label"])

    def kill(self, key):
        p = self.procs[key]
        if p.poll() is not None:
            raise RuntimeError(f"could not kill exited child {key}")
        p.kill()
        p.wait(timeout=2)
        self.t.add("process_exit", process=key, pid=p.pid, status=p.returncode)

    def result(self):
        while time.monotonic() < self.deadline:
            status, state = self.api("/result", timeout=1)
            if status == 200 and isinstance(state, dict) and state.get("complete"):
                self.t.add("result_observed", node=self.leader, epoch=state["epoch"])
                return state
            if self.cfg["mode"] == "C":
                readies = [e for e in self.t.events if e["event"] == "ready"]
                if readies:
                    self.leader = int(readies[-1]["node"])
            time.sleep(.015)
        raise TimeoutError("awaiting completed authoritative result")

    def run(self):
        c = self.cfg
        fault = c["fault"]
        for i, addr in enumerate(self.workers):
            self.launch(f"w{i}", ["worker", "--root", str(self.root), "--id", f"w{i}", "--addr", addr])
        self.cap_deadline = self.cap(5)
        for i, addr in enumerate(self.workers):
            self.health(f"w{i}", addr)
        for i in range(3 if c["mode"] == "C" else 1):
            self.start_coord(i)
        self.cap_deadline = self.cap(8)
        for i in range(3 if c["mode"] == "C" else 1):
            self.health(f"c{i}", self.coordinators[i])
        self.ready()
        if fault == "worker":
            gate = self.t.gate("completed_map", "task_done", c["ordinal"], lambda e: e["stage"] == "map")
        elif fault == "coord" and c.get("after_tasks"):
            gate = self.t.gate("completed_tasks", "task_done", c["after_tasks"])
        elif fault in ("coord", "pause"):
            gate = self.t.gate("durable_selection", "selected", c["ordinal"])
        elif fault in ("lost-ack", "quorum"):
            gate = self.t.gate("unselected_offer", "offered", c["ordinal"])
        self.submit()
        if fault != "none":
            e = self.hit(gate)
            if fault == "worker":
                self.worker_fault(e, gate)
            elif fault in ("coord", "lost-ack"):
                self.coord_fault(e, gate)
            elif fault == "pause":
                self.pause_fault(e, gate)
            elif fault == "quorum":
                self.quorum_fault(e, gate)
        state = self.result()
        if c["mode"] in ("B", "C"):
            self.submit(retry=True)
        return state

    def worker_fault(self, e, gate):
        worker = e["worker"]
        key = f"w{self.workers.index(worker)}"
        fields = dict(kind="worker", worker=worker, part=e["part"], epoch=e["epoch"], node=e["node"])
        self.t.add("fault_sent", **fields)
        self.kill(key)
        self.t.add("fault_confirmed", **fields)
        gate["release"].set()

    def coord_fault(self, e, gate):
        c = self.cfg
        fault = c["fault"]
        old = self.leader
        if fault == "lost-ack":
            reply = self.t.gate("selection_applied_before_http_reply", "selection_reply")
            select = dict(epoch=e["epoch"], part=e["part"], object=e["object"])
            pending = self.threadpool.submit(self.api, "/select", select, old, 10)
            self.hit(reply)
            self.t.add("held_winner", part=e["part"], object=e["object"])
        fields = dict(kind=fault, node=old, epoch=e["epoch"], part=e["part"])
        self.t.add("fault_sent", **fields)
        self.kill(f"c{old}")
        killed = self.t.add("fault_confirmed", **fields)
        gate["release"].set()
        if fault == "lost-ack":
            reply["release"].set()
            status, body = pending.result(timeout=3)
            self.t.add("lost_reply", status=status, detail=str(body)[:150])
        if c["mode"] in ("A", "B"):
            time.sleep(c["delay"])
            self.generation += 1
            self.t.add("restart_launch", node=old, generation=self.generation)
            self.start_coord(old)
            new = self.ready(killed["seq"])
        else:
            new = self.ready(killed["seq"], old)
        if c["mode"] == "A":
            self.submit()
        else:
            self.submit(retry=True)
        if fault == "lost-ack":
            select["epoch"] = new["epoch"]
            status, state = self.api("/select", select)
            same = status == 200 and (state.get("winners") or {}).get(str(e["part"])) == e["object"]
            self.t.add("retry_selection", same=same, status=status, object=e["object"], part=e["part"])
        if c["mode"] == "C":
            self.start_coord(old)

    def pause_fault(self, e, gate):
        old = self.leader
        fields = dict(kind="pause", node=old, epoch=e["epoch"], part=e["part"])
        self.t.add("held_winner", part=e["part"], object=e["object"])
        p = self.procs[f"c{old}"]
        self.t.add("fault_sent", **fields)
        os.kill(p.pid, signal.SIGSTOP)
        _, status = os.waitpid(p.pid, os.WUNTRACED)
        if not os.WIFSTOPPED(status):
            raise RuntimeError("leader was not stopped")
        hit = self.t.add("fault_confirmed", **fields)
        new = self.ready(hit["seq"], old)
        worker = self.workers[self.cfg["seed"] % 3]
        status, detail = rpc(worker, "/epoch", {"epoch": new["epoch"]})
        if status != 200:
            raise RuntimeError(f"worker epoch observation failed: {status} {detail}")
        self.t.add("worker_observed", worker=worker, epoch=new["epoch"])
        os.kill(p.pid, signal.SIGCONT)
        self.t.add("resumed", node=old, pid=p.pid)
        gate["release"].set()
        body = dict(job=e["job"], stage="map", part=0, epoch=e["epoch"], attempt="stale-probe", inputs=[])
        status, detail = rpc(worker, "/execute", body)
        self.t.add("stale_execute", status=status, detail=detail, worker=worker, epoch=e["epoch"],
                   rejected=status in (400, 403, 409, 412) and "epoch" in str(detail).lower())
        status, detail = self.api("/result", node=old)
        self.t.add("former_result", status=status, rejected=status in (409, 503), node=old)
        status, detail = self.api("/select", dict(epoch=e["epoch"], part=e["part"], object=e["object"]))
        self.t.add("stale_select", status=status, detail=str(detail)[:180],
                   rejected=status in (400, 403, 409, 412, 503) and "epoch" in str(detail).lower())

    def quorum_fault(self, e, gate):
        old = self.leader
        def snapshot(label):
            status, state = self.api("/local", node=old)
            if status != 200:
                raise RuntimeError(f"local snapshot failed: {status}")
            self.t.add(label, node=old, winners=state.get("winners") or {}, history=state.get("history") or [])
        snapshot("local_before")
        dead = [i for i in range(3) if i != old]
        fields = dict(kind="quorum", node=old, lost=dead, epoch=e["epoch"])
        self.t.add("fault_sent", **fields)
        for i in dead:
            self.kill(f"c{i}")
        self.t.add("fault_confirmed", **fields)
        status, detail = self.api("/select", dict(epoch=e["epoch"], part=e["part"], object=e["object"]), timeout=5)
        self.t.add("fresh_select", status=status, detail=str(detail)[:180], part=e["part"], attempt=e["attempt"])
        status, detail = self.api("/result", node=old)
        self.t.add("isolated_result", status=status, rejected=status in (409, 503))
        snapshot("local_during")
        self.t.add("quorum_restore", nodes=dead)
        for i in dead:
            self.start_coord(i)
        gate["release"].set()

    def close(self):
        for p in self.procs.values():
            if p.poll() is None:
                with contextlib.suppress(ProcessLookupError):
                    p.kill()
        for p in self.procs.values():
            p.wait(timeout=3)
        self.t.close()
        self.threadpool.shutdown(wait=True)


def run_one(binary, root, cfg, *, on_start=None):
    root = root.resolve()
    root.mkdir(parents=True, exist_ok=False)
    cfg = dict(cfg, request="request-1", job="job-1")
    write_json(root/"config.json", cfg)
    if on_start:
        on_start(root, cfg)
    trace = Trace(root)
    if on_start and cfg["mode"] == "C":
        (root/"visual-clock.ns").write_text(str(trace.wall_ns))
    run = None
    state, error = None, None
    try:
        subprocess.run([binary, "generate", "--root", str(root), "--seed", str(cfg["input_seed"]),
                        "--rows", str(cfg["rows"])], check=True, capture_output=True, timeout=12)
        subprocess.run([binary, "reference", "--root", str(root), "--out", str(root/"reference")],
                       check=True, capture_output=True, timeout=12)
        cfg["spec"] = json.dumps(json.loads((root/"input"/"spec.json").read_text()), separators=(",", ":"))
        cfg["input_fingerprint"] = hashlib.sha256(cfg["spec"].encode()).hexdigest()
        write_json(root/"config.json", cfg)
        run = Run(binary, root, cfg, trace)
        run.run_addresses = dict(workers=run.workers, coordinators=run.coordinators, raft=run.raft)
        write_json(root/"addresses.json", run.run_addresses)
        state = run.run()
        write_json(root/"result.json", state)
    except (OSError, KeyError, ValueError, TypeError, RuntimeError, subprocess.SubprocessError) as err:
        error = str(err)
        if isinstance(err, subprocess.CalledProcessError):
            error += " " + err.stderr.decode(errors="replace")[:500]
        trace.add("run_error", detail=error)
    finally:
        if run:
            run.close()
        else:
            trace.close()
    issues, missing = evaluate(root, cfg, state, trace.events)
    result = dict(id=cfg["id"], mode=cfg["mode"], fault=cfg["fault"], delay=cfg["delay"],
                  timeout_ms=cfg["timeout_ms"], input_fingerprint=cfg.get("input_fingerprint"), completed=bool(state and state.get("complete")),
                  status="violation" if issues else "inconclusive" if missing or error else "pass",
                  violations=issues, missing=missing, error=error, metrics=metrics(trace.events, executions(root)))
    write_json(root/"observation.json", result)
    return result

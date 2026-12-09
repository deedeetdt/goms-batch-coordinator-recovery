"""Check the authoritative snapshot and observed fault evidence independently of scheduling."""
import hashlib
import json
from collections import Counter
from pathlib import Path


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def output_checks(root, state):
    issues = []
    expected = {"0", "1", "2"}
    manifest = state.get("manifest") or {}
    history = state.get("history") or []
    if not state.get("complete"):
        return ["result is incomplete"]
    if set(manifest) != expected:
        issues.append("manifest partition coverage")
    if Counter(str(item["part"]) for item in history) != Counter(expected):
        issues.append("acceptance history must contain one transition per partition")
    for item in history:
        if item.get("object") != manifest.get(str(item["part"])):
            issues.append(f"history and manifest disagree on {item['part']}")
    if state.get("winners") != manifest:
        issues.append("manifest differs from state-machine winners")
    for part in sorted(expected & set(manifest)):
        obj = manifest[part]
        attempt = obj.get("attempt", "")
        job = state.get("job", "")
        expected_path = Path("objects", job, part, attempt, "result.jsonl")
        if (not attempt or not job or any(Path(piece).name != piece or piece in (".", "..")
                for piece in [attempt, job]) or str(expected_path) != obj.get("path")):
            issues.append(f"invalid object identity for {part}")
            continue
        path = root / expected_path
        if not path.is_file() or path.resolve() != path.absolute():
            # The run root itself may use the /tmp -> /private/tmp system alias.
            if not path.is_file() or path.resolve() != root.resolve() / expected_path:
                issues.append(f"missing or noncanonical object for {part}")
                continue
        data = path.read_bytes()
        try:
            marker = json.loads((path.parent/"complete.json").read_text())
            a = marker["artifact"]
            if (a["stage"] != "bucket" or a["job"] != job or str(a["part"]) != part
                    or any(a.get(k) != obj[k] for k in ("path","attempt","digest"))
                    or marker["bytes"] != len(data)):
                issues.append(f"completion descriptor mismatch for {part}")
        except (OSError, ValueError, KeyError, TypeError):
            issues.append(f"missing or malformed completion descriptor for {part}")
        if hashlib.sha256(data).hexdigest() != obj.get("digest"):
            issues.append(f"object digest mismatch for {part}")
        if data != (root / "reference" / f"{part}.jsonl").read_bytes():
            issues.append(f"reference byte mismatch for {part}")
    return issues


def evaluate(root, cfg, state, trace):
    """No empty/default observation can make a required check pass."""
    issues, missing = [], []
    mode, fault = cfg["mode"], cfg["fault"]
    events = lambda name: [e for e in trace if e["event"] == name]
    if [e.get("seq") for e in trace] != list(range(1, len(trace)+1)):
        missing.append("supervisor event sequence has gaps")
    for marker in ("submit_start", "submitted", "ready", "task_start", "result_observed"):
        if not events(marker):
            missing.append("missing " + marker + " event")
    if not executions(root):
        missing.append("worker execution records absent")
    if state is None or not state.get("complete"):
        missing.append("no completed authoritative result")
    else:
        issues.extend(output_checks(root, state))
        if state.get("request") != cfg["request"] or state.get("spec") != cfg["spec"]:
            issues.append("authoritative request/spec differ from submission")
        expected_job = cfg["job"] + ("-g2" if mode == "A" and fault == "coord" else "")
        if state.get("job") != expected_job:
            issues.append("unexpected authoritative job identity")
    if mode in ("B", "C"):
        replay = events("client_retry")
        if not replay:
            missing.append("no request deduplication response")
        for e in replay:
            if e["status"] != 200 or e.get("returned_job") != cfg["job"] or e.get("returned_request") != cfg["request"]:
                issues.append("retry failed to return original logical job")
    if fault != "none":
        if not events("fault_confirmed"):
            missing.append("fault was not confirmed")
        if not events("gate_enter"):
            missing.append("named failpoint was not reached")
    if cfg.get("after_tasks"):
        sent = events("fault_sent")
        gates = [e for e in events("gate_enter") if e.get("label") == "completed_tasks"]
        if not sent or len(gates) != 1:
            missing.append("missing task-count crash evidence")
        else:
            completed = [e for e in events("task_done") if e["seq"] < sent[0]["seq"]]
            if (not completed or len(completed) != cfg["after_tasks"]
                    or completed[-1]["seq"] != gates[0]["source"]
                    or gates[0]["seq"] >= sent[0]["seq"]):
                issues.append("coordinator crash missed the planned task boundary")
    if fault == "worker" and events("fault_confirmed"):
        killed = events("fault_confirmed")[0]
        if not any(e.get("part") == killed["part"] and e.get("stage") == "map"
                   and e.get("worker") != killed["worker"] and e["seq"] > killed["seq"]
                   for e in events("task_done")):
            missing.append("no replacement map on surviving worker")
    if fault in ("lost-ack", "pause"):
        labels = events("held_winner")
        if not labels or state is None:
            missing.append("missing pre-fault winner or final snapshot")
        elif (state.get("manifest") or {}).get(str(labels[0]["part"])) != labels[0]["object"]:
            issues.append("pre-fault selection changed")
    if fault == "lost-ack":
        if not events("lost_reply") or not events("retry_selection"):
            missing.append("missing lost reply or retry response")
        else:
            if events("lost_reply")[0]["status"] != 0:
                issues.append("original selection received an HTTP response")
            if not events("retry_selection")[0]["same"]:
                issues.append("selection retry failed to return original winner")
    if fault in ("coord", "lost-ack", "pause") and events("fault_confirmed"):
        hit = events("fault_confirmed")[0]
        if not any(e["seq"] > hit["seq"] and int(e.get("epoch", 0)) > int(hit["epoch"])
                   and (mode != "C" or str(e["node"]) != str(hit["node"])) for e in events("ready")):
            missing.append("successor did not establish a higher epoch")
    if fault == "pause":
        for name in ["worker_observed", "stale_execute", "former_result", "stale_select"]:
            if not events(name):
                missing.append(f"missing {name} probe")
        if events("worker_observed") and events("stale_execute"):
            obs, probe = events("worker_observed")[0], events("stale_execute")[0]
            if obs["seq"] >= probe["seq"] or obs["epoch"] <= probe["epoch"] or obs["worker"] != probe["worker"]:
                issues.append("stale test lacks same worker and newer observed epoch")
        for name in ["stale_execute", "former_result", "stale_select"]:
            if events(name) and not events(name)[0]["rejected"]:
                issues.append(f"{name} was not explicitly rejected")
    if fault == "quorum":
        marks = {name: events(name) for name in ["local_before", "fresh_select", "isolated_result", "local_during", "quorum_restore"]}
        if not all(marks.values()):
            missing.append("incomplete no-majority evidence")
        else:
            hit = events("fault_confirmed")
            before, fresh, read, during, restore = [v[0] for v in marks.values()]
            if not hit or not before["seq"] < hit[0]["seq"] < fresh["seq"] < during["seq"] < restore["seq"]:
                missing.append("no-majority probe is outside the confirmed outage")
            if str(fresh["part"]) in before["winners"] or not fresh.get("attempt"):
                issues.append("no-majority proposal was not fresh")
            if fresh["status"] == 200 or before["winners"] != during["winners"] or before["history"] != during["history"]:
                issues.append("new selection acknowledged or applied without a majority")
            if not read["rejected"]:
                issues.append("result did not explicitly refuse isolated read")
            if fresh["status"] == 0:
                missing.append("no-majority write transport outcome unknown")
    return issues, missing


def executions(root):
    """A durable worker-side record is written when actual task execution starts."""
    return [json.loads(line) for log in sorted((root/"workers").glob("*/executions.jsonl"))
            for line in log.read_text().splitlines() if line]


def metrics(trace, starts=None):
    def first(name, after=0):
        return next((e for e in trace if e["event"] == name and e["seq"] > after), None)
    def span(start, end):
        return round(end["ms"] - start["ms"], 3) if start and end else None
    fault = first("fault_sent")
    detected = first("fault_confirmed") if fault else None
    if fault and fault.get("kind") == "worker":
        detected = next((e for e in trace if e["seq"] > fault["seq"] and
                         e["event"] == "worker_unavailable" and e.get("worker") == fault.get("worker")), None)
    after = fault["seq"] if fault else len(trace)
    ready = first("ready", after)
    reconcile_from = ready if ready else detected
    reconciled = first("reconciled", reconcile_from["seq"]) if reconcile_from else None
    progress = next((e for e in trace if e["seq"] > after and
                     e["event"] in ("task_done", "selected", "complete")), None)
    end = first("result_observed")
    attempts = {}
    for e in trace:
        if e["event"] == "task_start":
            attempts.setdefault((e["stage"], e["part"]), set()).add(e["attempt"])
    actual = Counter((r["stage"], r["part"]) for r in (starts or []))
    finishes = {e["attempt"]:e for e in trace if e["event"] == "task_done"}
    executed = {e["attempt"] for e in (starts or [])}
    seen = set()
    observed_service = []
    for e in trace:
        if e["event"] != "task_start" or e["attempt"] not in executed:
            continue
        key = (e["stage"], e["part"])
        if key in seen and e["seq"] > after and e["attempt"] in finishes:
            observed_service.append(span(e, finishes[e["attempt"]]))
        seen.add(key)
    return dict(total_ms=span(first("submit_start"), end), fault_to_result_ms=span(fault, end),
                fault_to_progress_ms=span(fault, progress), detection_ms=span(fault, detected),
                restart_or_election_ms=span(detected, ready), reconciliation_ms=span(reconcile_from, reconciled),
                post_reconciliation_to_result_ms=span(reconciled, end),
                actual_restart_wait_ms=span(first("fault_confirmed"), first("restart_launch")),
                repeated_dispatches=sum(len(ids) - 1 for ids in attempts.values()),
                actual_executions=sum(actual.values()) if starts else None,
                repeated_executions=sum(n-1 for n in actual.values()) if starts else None,
                recomputed_completed_tasks=len(observed_service) if fault and starts else None,
                recomputed_service_ms=round(sum(observed_service), 3) if fault and starts else None)

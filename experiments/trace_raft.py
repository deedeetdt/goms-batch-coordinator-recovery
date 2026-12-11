"""Build a separate teaching binary with probes for the pinned HashiCorp Raft version."""
import json
from pathlib import Path
import subprocess
import tempfile
import shutil


def instrument(source):
    def replace(needle, replacement):
        nonlocal source
        if source.count(needle) != 1:
            raise ValueError("Raft probe no longer matches " + needle)
        source = source.replace(needle, replacement)

    def before(needle, probe):
        replace(needle, probe + "\n" + needle)

    replace('"io"', '"io"\n "os"\n "math/rand"')
    # Preserve v1.7.3's randomTimeout distribution and use the same timer for the probe and Raft.
    replace('heartbeatTimer := randomTimeout(r.config().HeartbeatTimeout)',
            'heartbeatTimer := r.traceHeartbeatTimer(r.config().HeartbeatTimeout)')
    replace('heartbeatTimer = randomTimeout(hbTimeout)', 'heartbeatTimer = r.traceHeartbeatTimer(hbTimeout)')
    before('r.logger.Warn("heartbeat timeout reached, starting election"',
           'r.traceElection("timeout", "", 0)')
    before('err := prevoteTrans.RequestPreVote(', 'r.traceElection("pre_request", peer.ID, 0)')
    before('err := r.trans.RequestVote(', 'r.traceElection("vote_request", peer.ID, 0)')
    before('preVoteGrantedVotes++', 'r.traceElection("pre_yes", preVote.voterID, 0)')
    before('preVoteRefusedVotes++', 'r.traceElection("pre_no", preVote.voterID, 0)')
    before('grantedVotes++', 'r.traceElection("vote_yes", vote.voterID, 0)')
    before('r.logger.Info("election won",', 'r.traceElection("won", "", int64(grantedVotes))')
    replace('resp.Success = true\n\tr.setLastContact()\n}\n\n// processConfigurationLogEntry',
            'resp.Success = true\n\tr.setLastContact()\n\tr.traceElection("contact", ServerID(a.ID), int64(len(a.Entries)))\n}\n\n// processConfigurationLogEntry')
    return source + r"""
func (r *Raft) traceElection(kind string, peer ServerID, value int64) {
    fmt.Fprintf(os.Stderr, "BATCHRAFT %d %s %s %s %d\n", time.Now().UnixNano(), r.localID, kind, peer, value)
}

func (r *Raft) traceHeartbeatTimer(minVal time.Duration) <-chan time.Time {
    if minVal == 0 { return nil }
    delay := minVal + time.Duration(rand.Int63()) % minVal
    deadline := time.Now().Add(delay)
    timer := time.After(delay)
    r.traceElection("check", "", deadline.UnixNano())
    return timer
}
"""


def build():
    info = json.loads(subprocess.check_output(["go", "list", "-m", "-json", "github.com/hashicorp/raft"]))
    if info["Version"] != "v1.7.3" or "Replace" in info:
        raise ValueError("Check probe compatibility with the installed Raft source first")
    original = Path(info["Dir"]) / "raft.go"
    with tempfile.TemporaryDirectory() as td:
        copy = Path(td) / "raft"
        shutil.copytree(original.parent, copy, copy_function=shutil.copyfile)
        (copy / "raft.go").write_text(instrument(original.read_text()))
        mod = Path(td) / "demo.mod"
        shutil.copyfile("go.mod", mod)
        shutil.copyfile("go.sum", mod.with_suffix(".sum"))
        subprocess.run(["go", "mod", "edit", "-modfile", str(mod),
                        "-replace", "github.com/hashicorp/raft="+str(copy)], check=True)
        subprocess.run(["go", "build", "-modfile", str(mod), "-trimpath", "-buildvcs=false",
                        "-o", "bin/batchlab-traced", "./cmd/batchlab"], check=True)


if __name__ == "__main__":
    build()

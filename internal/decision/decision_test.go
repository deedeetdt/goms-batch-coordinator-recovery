package decision

import (
	"bytes"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func openStore(t *testing.T, c Config) *Store {
	t.Helper()
	s, err := Open(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func mustApply(t *testing.T, s *Store, c Command) State {
	t.Helper()
	state, err := s.Apply(c)
	if err != nil {
		t.Fatalf("apply %+v: %v", c, err)
	}
	return state
}

func epoch(n uint64) Command { return Command{Kind: "epoch", Epoch: n} }
func submit(n uint64) Command {
	return Command{Kind: "submit", Epoch: n, Job: "j", Request: "r", Spec: "workload"}
}
func selectPart(n uint64, p int, attempt string) Command {
	return Command{Kind: "select", Job: "j", Epoch: n, Part: p, Object: Object{Attempt: attempt, Path: "objects/" + attempt, Digest: "digest-" + attempt}}
}

func TestConditionalDecisionsAndImmutableViews(t *testing.T) {
	s := openStore(t, Config{Mode: "A"})
	mustApply(t, s, epoch(11))
	mustApply(t, s, submit(11))
	mustApply(t, s, selectPart(11, 0, "first"))
	retry := mustApply(t, s, selectPart(11, 0, "replacement"))
	if retry.Winners[0].Attempt != "first" || len(retry.History) != 1 {
		t.Fatal(retry)
	}
	mustApply(t, s, epoch(12))
	duplicate := submit(11)
	duplicate.Job = "other-generated-id"
	if got := mustApply(t, s, duplicate); got.Job != "j" {
		t.Fatal(got)
	}
	conflictingSpec := duplicate
	conflictingSpec.Spec = "different"
	anotherRequest := submit(12)
	anotherRequest.Request = "other-request"
	wrongJob := selectPart(12, 1, "candidate")
	wrongJob.Job = "other-job"
	for _, bad := range []Command{conflictingSpec, anotherRequest, wrongJob, epoch(12), epoch(14), selectPart(11, 1, "stale"), selectPart(12, 3, "invalid"), {Kind: "complete", Epoch: 12}} {
		if _, err := s.Apply(bad); err == nil {
			t.Fatalf("accepted invalid proposal %+v", bad)
		}
	}
	for p := 1; p < 3; p++ {
		mustApply(t, s, selectPart(12, p, fmt.Sprint(p)))
	}
	got := mustApply(t, s, Command{Kind: "complete", Epoch: 12})
	if !got.Complete || !reflect.DeepEqual(got.Manifest, got.Winners) || len(got.History) != 3 {
		t.Fatal(got)
	}
	got.Manifest[0] = Object{}
	got.Winners[0] = Object{}
	got.History[0].Object = Object{}
	retry = mustApply(t, s, selectPart(12, 0, "try-after-completion"))
	if retry.Manifest[0].Attempt != "first" || retry.Winners[0].Attempt != "first" || retry.History[0].Object.Attempt != "first" {
		t.Fatal("caller mutated live decisions", retry)
	}
	if fresh := openStore(t, Config{Mode: "A"}).Local(); fresh.Epoch != 0 || fresh.Job != "" {
		t.Fatal(fresh)
	}
}

func TestWALReplayAndTornTail(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{Mode: "B", Dir: dir}
	s := openStore(t, cfg)
	if other, err := Open(cfg); err == nil {
		other.Close()
		t.Fatal("second writer obtained WAL lock")
	}
	mustApply(t, s, epoch(1))
	mustApply(t, s, submit(1))
	for p := 0; p < 3; p++ {
		mustApply(t, s, selectPart(1, p, fmt.Sprint(p)))
	}
	before := mustApply(t, s, Command{Kind: "complete", Epoch: 1})
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "decisions.wal")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	torn := append(bytes.Clone(data), []byte("4000aa incomplete")...)
	if err := os.WriteFile(path, torn, 0600); err != nil {
		t.Fatal(err)
	}
	reopened := openStore(t, cfg)
	if got := reopened.Local(); !reflect.DeepEqual(before, got) {
		t.Fatal(got)
	}
	repaired, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(data, repaired) {
		t.Fatal("torn tail was not removed", err)
	}
	mustApply(t, reopened, epoch(2))
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	if openStore(t, cfg).Local().Epoch != 2 {
		t.Fatal("failed to append after truncation")
	}
}

func TestWALRejectsCompleteCorruptRecord(t *testing.T) {
	cfg := Config{Mode: "B", Dir: t.TempDir()}
	s := openStore(t, cfg)
	mustApply(t, s, epoch(1))
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(cfg.Dir, "decisions.wal")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[10] ^= 0x01
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if corrupted, err := Open(cfg); err == nil {
		corrupted.Close()
		t.Fatal("accepted corrupt complete record")
	}
}

func TestRaftCommitRecoveryAndQuorum(t *testing.T) {
	cfg := Config{Mode: "C", Dir: t.TempDir(), Timeout: 150 * time.Millisecond}
	// Hold all ephemeral ports simultaneously so the OS assigns distinct ports.
	listeners := make([]net.Listener, 0, 3)
	for range 3 {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { l.Close() })
		listeners = append(listeners, l)
		cfg.Peers = append(cfg.Peers, l.Addr().String())
	}
	var nodes [3]*Store
	for id, l := range listeners {
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		cfg.ID = id
		nodes[id] = openStore(t, cfg)
	}
	leader := func() int {
		t.Helper()
		deadline := time.Now().Add(8 * time.Second)
		for time.Now().Before(deadline) {
			for i, s := range nodes {
				if s != nil && s.Leader() {
					if _, err := s.Read(); err == nil {
						return i
					}
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatal("no quorum-confirmed leader")
		return -1
	}
	id := leader()
	mustApply(t, nodes[id], epoch(1))
	mustApply(t, nodes[id], submit(1))
	mustApply(t, nodes[id], selectPart(1, 0, "chosen"))
	if _, err := nodes[id].Apply(selectPart(2, 1, "future")); err == nil {
		t.Fatal("lost FSM rejection")
	}
	if _, err := nodes[(id+1)%3].Read(); err == nil {
		t.Fatal("follower returned authoritative read")
	}
	if err := nodes[id].raft.node.Snapshot().Error(); err != nil {
		t.Fatal(err)
	}
	// The original leader dies after committing a selection, before a retry.
	if err := nodes[id].Close(); err != nil {
		t.Fatal(err)
	}
	nodes[id] = nil
	replacement := leader()
	mustApply(t, nodes[replacement], epoch(2))
	retry := mustApply(t, nodes[replacement], selectPart(2, 0, "retry"))
	if retry.Winners[0].Attempt != "chosen" || len(retry.History) != 1 {
		t.Fatal(retry)
	}
	cfg.ID = id
	nodes[id] = openStore(t, cfg)
	if got := nodes[id].Local(); got.Winners[0].Attempt != "chosen" {
		t.Fatalf("restart failed to restore snapshot: %+v", got)
	}
	// Stop both followers. A surviving former leader cannot approve reads/writes.
	for i, s := range nodes {
		if i != replacement {
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			nodes[i] = nil
		}
	}
	if _, err := nodes[replacement].Apply(selectPart(2, 1, "isolated")); err == nil {
		t.Fatal("committed without a majority")
	}
	if _, err := nodes[replacement].Read(); err == nil {
		t.Fatal("authoritative read without a majority")
	}
	if got := nodes[replacement].Local(); len(got.History) != 1 {
		t.Fatal(got)
	}
}

package decision

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/hashicorp/raft"
	raftbolt "github.com/hashicorp/raft-boltdb/v2"
	"go.etcd.io/bbolt"
)

type raftNode struct {
	node      *raft.Raft
	transport *raft.NetworkTransport
	db        *raftbolt.BoltStore
	budget    time.Duration
}

func openRaft(c Config, s *Store) (_ *raftNode, err error) {
	if c.Dir == "" || len(c.Peers) != 3 || c.ID < 0 || c.ID >= len(c.Peers) {
		return nil, errors.New("Raft needs a data directory, three peer addresses and a replica ID from 0 to 2")
	}
	if c.Timeout == 0 {
		c.Timeout = 300 * time.Millisecond
	}
	cfg := raft.DefaultConfig()
	cfg.LocalID = raft.ServerID(strconv.Itoa(c.ID))
	cfg.HeartbeatTimeout, cfg.ElectionTimeout = c.Timeout, c.Timeout
	cfg.LeaderLeaseTimeout = c.Timeout / 2
	cfg.CommitTimeout = min(10*time.Millisecond, c.Timeout/5)
	cfg.LogLevel = "WARN"
	cfg.SnapshotThreshold, cfg.TrailingLogs, cfg.SnapshotInterval = 32, 16, 3*time.Second
	if err := raft.ValidateConfig(cfg); err != nil {
		return nil, err
	}
	var cluster raft.Configuration
	addrs := make(map[string]bool)
	for i, addr := range c.Peers {
		if addr == "" || addrs[addr] {
			return nil, errors.New("Raft peers need three distinct addresses")
		}
		addrs[addr] = true
		cluster.Servers = append(cluster.Servers, raft.Server{
			Suffrage: raft.Voter, ID: raft.ServerID(strconv.Itoa(i)), Address: raft.ServerAddress(addr),
		})
	}
	dir := filepath.Join(c.Dir, "raft-"+strconv.Itoa(c.ID))
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	db, err := raftbolt.New(raftbolt.Options{
		Path: filepath.Join(dir, "raft.db"), BoltOptions: &bbolt.Options{Timeout: c.Timeout},
	})
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			db.Close()
		}
	}()
	snaps, err := raft.NewFileSnapshotStore(dir, 2, io.Discard)
	if err != nil {
		return nil, err
	}
	transport, err := raft.NewTCPTransport(c.Peers[c.ID], nil, 3, c.Timeout, io.Discard)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			transport.Close()
		}
	}()
	exists, err := raft.HasExistingState(db, db, snaps)
	if err != nil {
		return nil, err
	}
	// Bootstrap exactly once, on replica zero. Followers learn the static
	// three-voter configuration through replication. Never re-bootstrap a disk.
	if c.ID == 0 && !exists {
		if err := raft.BootstrapCluster(cfg, db, db, snaps, transport, cluster); err != nil {
			return nil, err
		}
	}
	node, err := raft.NewRaft(cfg, &replicatedFSM{s}, db, db, snaps, transport)
	if err != nil {
		return nil, err
	}
	return &raftNode{node: node, transport: transport, db: db, budget: max(time.Second, 4*c.Timeout)}, nil
}

func (r *raftNode) close() error {
	return errors.Join(r.node.Shutdown().Error(), r.transport.Close(), r.db.Close())
}

func (r *raftNode) leader() bool { return r.node.State() == raft.Leader }

type result struct {
	state State
	err   error
}

// Raft's timeout parameters bound enqueueing, not commitment. The caller's
// deadline covers both. A timed-out proposal may commit and must be retried
// with the same identifiers. Shutdown/leadership loss resolves pending futures.
func (r *raftNode) bounded(op func() result) (State, error) {
	done := make(chan result, 1)
	timer := time.NewTimer(r.budget)
	defer timer.Stop()
	go func() { done <- op() }()
	select {
	case res := <-done:
		return res.state, res.err
	case <-timer.C:
		return State{}, context.DeadlineExceeded
	}
}

func (r *raftNode) read(s *Store) (State, error) {
	return r.bounded(func() result {
		term := r.node.CurrentTerm()
		if err := r.node.VerifyLeader().Error(); err != nil {
			return result{err: err}
		}
		if err := r.node.Barrier(r.budget).Error(); err != nil {
			return result{err: err}
		}
		value := s.Local()
		if !r.leader() || r.node.CurrentTerm() != term {
			return result{err: raft.ErrLeadershipLost}
		}
		return result{state: value}
	})
}

func (r *raftNode) apply(c Command) (State, error) {
	body, err := json.Marshal(c)
	if err != nil {
		return State{}, err
	}
	return r.bounded(func() result {
		f := r.node.Apply(body, r.budget)
		if err := f.Error(); err != nil {
			return result{err: err}
		}
		// A committed proposal can still be rejected by the application FSM.
		res, ok := f.Response().(result)
		if !ok {
			return result{err: fmt.Errorf("unexpected Raft FSM response %T", f.Response())}
		}
		return res
	})
}

type replicatedFSM struct{ store *Store }

func (f *replicatedFSM) Apply(entry *raft.Log) any {
	var c Command
	if err := json.Unmarshal(entry.Data, &c); err != nil {
		return result{err: err}
	}
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	next, _, err := transition(f.store.state, c, false)
	if err != nil {
		return result{err: err}
	}
	f.store.state = next
	return result{state: next.clone()}
}

func (f *replicatedFSM) Snapshot() (raft.FSMSnapshot, error) {
	return snapshot{f.store.Local()}, nil
}

func (f *replicatedFSM) Restore(src io.ReadCloser) error {
	defer src.Close()
	var restored State
	if err := json.NewDecoder(src).Decode(&restored); err != nil {
		return err
	}
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	f.store.state = restored
	return nil
}

type snapshot struct{ state State }

func (snap snapshot) Persist(sink raft.SnapshotSink) error {
	if err := json.NewEncoder(sink).Encode(snap.state); err != nil {
		return errors.Join(err, sink.Cancel())
	}
	return sink.Close()
}
func (snapshot) Release() {}

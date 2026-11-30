// Package decision defines the one-job-per-run state machine shared by all
// coordinator modes. Workers publish immutable objects before proposing them.
package decision

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
)

type Config struct {
	Mode    string        `json:"mode"`
	Dir     string        `json:"dir"`
	ID      int           `json:"id"`
	Peers   []string      `json:"peers"`
	Timeout time.Duration `json:"timeout"`
}

type Command struct {
	Kind    string `json:"kind"`
	Request string `json:"request,omitempty"`
	Job     string `json:"job,omitempty"`
	Spec    string `json:"spec,omitempty"`
	Epoch   uint64 `json:"epoch"`
	Part    int    `json:"part"`
	Object  Object `json:"object"`
}

type Object struct {
	Attempt string `json:"attempt"`
	Path    string `json:"path"`
	Digest  string `json:"digest"`
}

type Acceptance struct {
	Part   int    `json:"part"`
	Object Object `json:"object"`
}

type State struct {
	Epoch    uint64         `json:"epoch"`
	Request  string         `json:"request"`
	Job      string         `json:"job"`
	Spec     string         `json:"spec"`
	Winners  map[int]Object `json:"winners"`
	History  []Acceptance   `json:"history"`
	Complete bool           `json:"complete"`
	Manifest map[int]Object `json:"manifest"`
}

const finalPartitions = 3

func (s State) clone() State {
	s.Winners = maps.Clone(s.Winners)
	s.Manifest = maps.Clone(s.Manifest)
	s.History = slices.Clone(s.History)
	return s
}

// transition treats its input as immutable. An acknowledged retry returns the
// original decision without appending another acceptance to the job history.
func transition(s State, c Command, freshMemoryRun bool) (State, bool, error) {
	if c.Kind == "epoch" {
		firstMemoryEpoch := freshMemoryRun && s.Epoch == 0
		if c.Epoch <= s.Epoch || (!firstMemoryEpoch && c.Epoch != s.Epoch+1) {
			return s, false, fmt.Errorf("invalid epoch proposal %d after %d", c.Epoch, s.Epoch)
		}
		s.Epoch = c.Epoch
		return s, true, nil
	}
	if c.Kind == "submit" && s.Request != "" && c.Request == s.Request {
		if c.Spec != s.Spec {
			return s, false, errors.New("request already admitted with another specification")
		}
		return s, false, nil
	}
	if s.Epoch == 0 || c.Epoch != s.Epoch {
		return s, false, fmt.Errorf("stale or unestablished epoch %d, current %d", c.Epoch, s.Epoch)
	}
	switch c.Kind {
	case "submit":
		if s.Job != "" {
			return s, false, errors.New("this run already contains another request")
		}
		if c.Job == "" || c.Request == "" || c.Spec == "" {
			return s, false, errors.New("submission requires job, request and specification")
		}
		s.Job, s.Request, s.Spec = c.Job, c.Request, c.Spec
		s.Winners = make(map[int]Object)
	case "select", "complete":
		if s.Job == "" || (c.Job != "" && c.Job != s.Job) {
			return s, false, errors.New("no matching admitted job")
		}
		if c.Kind == "complete" {
			if s.Complete {
				return s, false, nil
			}
			if len(s.Winners) != finalPartitions {
				return s, false, errors.New("all three final selections are required")
			}
			s.Manifest = maps.Clone(s.Winners)
			s.Complete = true
			return s, true, nil
		}
		if c.Part < 0 || c.Part >= finalPartitions || c.Object.Attempt == "" || c.Object.Path == "" || c.Object.Digest == "" {
			return s, false, errors.New("selection requires a final partition and a complete object reference")
		}
		if _, selected := s.Winners[c.Part]; selected {
			return s, false, nil
		}
		s = s.clone()
		s.Winners[c.Part] = c.Object
		s.History = append(s.History, Acceptance{Part: c.Part, Object: c.Object})
	default:
		return s, false, fmt.Errorf("unknown command %q", c.Kind)
	}
	return s, true, nil
}

type Store struct {
	mu             sync.RWMutex
	state          State
	wal            *os.File
	raft           *raftNode
	freshMemoryRun bool
	failure        error
	closeOnce      sync.Once
	closeErr       error
}

func Open(c Config) (*Store, error) {
	s := &Store{}
	switch strings.ToUpper(c.Mode) {
	case "A":
		s.freshMemoryRun = true
	case "B":
		if err := s.openWAL(c.Dir); err != nil {
			return nil, err
		}
	case "C":
		node, err := openRaft(c, s)
		if err != nil {
			return nil, err
		}
		s.raft = node
	default:
		return nil, fmt.Errorf("unknown coordinator mode %q", c.Mode)
	}
	return s, nil
}

// Leader and Term are scheduling hints. Only Read authorizes a result.
func (s *Store) Leader() bool {
	if s.raft != nil {
		return s.raft.leader()
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.failure == nil
}

func (s *Store) Term() uint64 {
	if s.raft != nil {
		return s.raft.node.CurrentTerm()
	}
	return 1
}

// Local is a diagnostic snapshot and may lag the authoritative decisions.
func (s *Store) Local() State {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.state.clone()
}

func (s *Store) Read() (State, error) {
	if s.raft != nil {
		return s.raft.read(s)
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.failure != nil {
		return State{}, s.failure
	}
	return s.state.clone(), nil
}

func (s *Store) Apply(c Command) (State, error) {
	if s.raft != nil {
		return s.raft.apply(c)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failure != nil {
		return State{}, s.failure
	}
	next, changed, err := transition(s.state, c, s.freshMemoryRun)
	if err != nil {
		return State{}, err
	}
	if changed && s.wal != nil {
		if err := appendWAL(s.wal, c); err != nil {
			// A partial write or failed sync leaves the durable outcome uncertain.
			// Force a fresh replay before serving another command or read.
			s.failure = fmt.Errorf("WAL write failed, reopen required: %w", err)
			return State{}, s.failure
		}
	}
	s.state = next
	return next.clone(), nil
}

func (s *Store) Close() error {
	s.closeOnce.Do(func() {
		if s.raft != nil {
			s.closeErr = s.raft.close()
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		s.failure = errors.New("decision store closed")
		if s.wal != nil {
			s.closeErr = s.wal.Close() // Closing the file also releases its exclusive lock.
		}
	})
	return s.closeErr
}

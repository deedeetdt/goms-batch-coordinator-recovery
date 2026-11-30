package coordinator

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/deedeetdt/goms-batch-coordinator-recovery/internal/decision"
	"github.com/deedeetdt/goms-batch-coordinator-recovery/internal/worker"
)

// lead owns all scheduler state. Each election creates a new cache of worker
// locations; only selections and job decisions survive in the backend.
func (s *server) lead(ctx context.Context) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	var term uint64
	var run *schedule
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if !s.store.Leader() {
			s.active.Store(0)
			term = 0
			run = nil
			continue
		}
		current := s.store.Term()
		if run == nil || term != current {
			s.active.Store(0)
			prev, err := s.store.Read()
			if err != nil {
				continue
			}
			epoch := prev.Epoch + 1
			if s.cfg.Mode == "A" && s.cfg.Generation > epoch {
				epoch = s.cfg.Generation
			}
			s.event("elected", epoch, nil)
			st, err := s.store.Apply(decision.Command{Kind: "epoch", Epoch: epoch})
			if err != nil {
				continue
			}
			term = current
			run = &schedule{s: s, epoch: st.Epoch, term: term, job: st.Job}
			s.active.Store(st.Epoch)
			s.event("ready", st.Epoch, nil)
			run.reconcile()
		}
		st := s.store.Local()
		if st.Epoch != run.epoch {
			run = nil
			continue
		}
		if st.Job == "" || st.Complete {
			continue
		}
		if run.job != st.Job {
			run.job = st.Job
			run.reconcile()
		}
		err := run.advance(st)
		if err != nil {
			s.event("failure", run.epoch, map[string]any{"job": run.job, "error": err.Error()})
			time.Sleep(20 * time.Millisecond)
			if run.current() {
				run.reconcile()
			}
		}
	}
}

type key struct {
	stage string
	part  int
}
type schedule struct {
	s           *server
	epoch, term uint64
	job         string
	cache       map[key]worker.Artifact
	live        []string
}

func (q *schedule) current() bool {
	return q.s.store.Leader() && q.s.store.Term() == q.term && q.s.store.Local().Epoch == q.epoch
}

func (q *schedule) rpc(addr, method, path string, body, out any) error {
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, "http://"+addr+path, reader)
	if err != nil {
		return err
	}
	if reader != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := q.s.rpc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("%s: %s", resp.Status, b)
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}

func (q *schedule) reconcile() {
	q.cache = make(map[key]worker.Artifact)
	q.live = nil
	for _, addr := range q.s.cfg.Workers {
		var inv []worker.Artifact
		err := q.rpc(addr, "POST", "/epoch", map[string]uint64{"epoch": q.epoch}, nil)
		if err == nil {
			err = q.rpc(addr, "GET", "/inventory", nil, &inv)
		}
		if err != nil {
			q.s.event("worker_unavailable", q.epoch, map[string]any{"job": q.job, "worker": addr, "error": err.Error()})
			continue
		}
		q.live = append(q.live, addr)
		for _, a := range inv {
			if a.Job != q.job || a.Part < 0 || a.Part >= 3 {
				continue
			}
			// Deterministic intermediates with different attempts are interchangeable.
			k := key{a.Stage, a.Part}
			if existing, ok := q.cache[k]; !ok || a.Attempt < existing.Attempt {
				q.cache[k] = a
			}
		}
	}
	q.s.event("reconciled", q.epoch, map[string]any{"job": q.job, "workers": len(q.live), "partitions": len(q.cache)})
}

func (q *schedule) advance(st decision.State) error {
	for part := 0; part < 3; part++ {
		if _, won := st.Winners[part]; won {
			continue
		}
		a, err := q.ensure("bucket", part)
		if err != nil {
			return err
		}
		obj := decision.Object{Attempt: a.Attempt, Path: a.Path, Digest: a.Digest}
		if err = q.s.validate(q.job, part, obj); err != nil {
			return err
		}
		fields := func() map[string]any {
			return map[string]any{"job": q.job, "part": part, "stage": "bucket", "attempt": a.Attempt, "worker": a.Worker, "object": obj}
		}
		q.s.event("offered", q.epoch, fields())
		if !q.current() {
			return errors.New("leadership changed before selection")
		}
		_, err = q.s.store.Apply(decision.Command{Kind: "select", Job: q.job, Part: part, Epoch: q.epoch, Object: obj})
		if err == nil {
			q.s.event("selected", q.epoch, fields())
		}
		return err
	}
	if !q.current() {
		return errors.New("leadership changed before completion")
	}
	_, err := q.s.store.Apply(decision.Command{Kind: "complete", Job: q.job, Epoch: q.epoch})
	if err == nil {
		q.s.event("complete", q.epoch, map[string]any{"job": q.job})
	}
	return err
}

// ensure walks backwards from an unavailable partition until it finds either
// a surviving worker artifact or a map task whose input is shared.
func (q *schedule) ensure(stage string, part int) (worker.Artifact, error) {
	var zero worker.Artifact
	if !q.current() {
		return zero, errors.New("leadership changed")
	}
	k := key{stage, part}
	if a, ok := q.cache[k]; ok {
		return a, nil
	}
	if len(q.live) == 0 {
		return zero, errors.New("no reachable workers")
	}
	parent := ""
	offset := 0
	switch stage {
	case "reduce":
		parent = "map"
		offset = 1
	case "bucket":
		parent = "reduce"
		offset = 2
	}
	var inputs []worker.Artifact
	if parent != "" {
		for i := 0; i < 3; i++ {
			a, err := q.ensure(parent, i)
			if err != nil {
				return zero, err
			}
			inputs = append(inputs, a)
		}
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return zero, err
	}
	t := worker.Task{Job: q.job, Stage: stage, Part: part, Attempt: hex.EncodeToString(id[:]), Epoch: q.epoch, Inputs: inputs}
	addr := q.live[(part+offset)%len(q.live)]
	fields := func() map[string]any {
		return map[string]any{"job": q.job, "stage": stage, "part": part, "attempt": t.Attempt, "worker": addr}
	}
	q.s.event("task_start", q.epoch, fields())
	var a worker.Artifact
	if err := q.rpc(addr, "POST", "/execute", t, &a); err != nil {
		return zero, err
	}
	if a.Job != t.Job || a.Stage != t.Stage || a.Part != t.Part || a.Attempt != t.Attempt {
		return zero, errors.New("worker returned a different attempt")
	}
	q.cache[k] = a
	q.s.event("task_done", q.epoch, fields())
	return a, nil
}

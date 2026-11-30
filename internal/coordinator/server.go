// Package coordinator schedules one fixed batch job per experiment.
package coordinator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/deedeetdt/goms-batch-coordinator-recovery/internal/decision"
	"github.com/deedeetdt/goms-batch-coordinator-recovery/internal/worker"
)

type Config struct {
	Root, Addr, Mode, Events string
	ID                       int
	Generation               uint64
	Workers, Peers           []string
	Timeout                  time.Duration
}

type server struct {
	cfg         Config
	store       *decision.Store
	spec        string
	active      atomic.Uint64
	rpc         *http.Client
	eventClient *http.Client
}

var safeID = regexp.MustCompile("^[A-Za-z0-9_-]{1,128}$")

func Serve(cfg Config) error {
	if len(cfg.Workers) != 3 {
		return errors.New("three worker addresses required")
	}
	b, err := os.ReadFile(filepath.Join(cfg.Root, "input", "spec.json"))
	if err != nil {
		return err
	}
	var compact bytes.Buffer
	if err = json.Compact(&compact, b); err != nil {
		return err
	}
	store, err := decision.Open(decision.Config{Mode: cfg.Mode, Dir: filepath.Join(cfg.Root, "coordinators"), ID: cfg.ID, Peers: cfg.Peers, Timeout: cfg.Timeout})
	if err != nil {
		return err
	}
	defer store.Close()
	s := &server{cfg: cfg, store: store, spec: compact.String(), rpc: &http.Client{Timeout: 3 * time.Second}, eventClient: &http.Client{Timeout: 3 * time.Minute}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) { respond(w, 200, "ok") })
	mux.HandleFunc("GET /local", func(w http.ResponseWriter, r *http.Request) { respond(w, 200, s.store.Local()) })
	mux.HandleFunc("GET /result", func(w http.ResponseWriter, r *http.Request) {
		if !s.available(w) {
			return
		}
		st, err := s.store.Read()
		if err != nil {
			http.Error(w, err.Error(), 503)
			return
		}
		respond(w, 200, st)
	})
	mux.HandleFunc("POST /submit", s.submit)
	mux.HandleFunc("POST /select", s.selectObject)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.lead(ctx)
	return http.ListenAndServe(cfg.Addr, mux)
}

func respond(w http.ResponseWriter, code int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		log.Printf("response: %v", err)
	}
}

func (s *server) available(w http.ResponseWriter) bool {
	if s.active.Load() == 0 || !s.store.Leader() {
		http.Error(w, "coordinator unavailable", 503)
		return false
	}
	return true
}

func (s *server) event(kind string, epoch uint64, fields map[string]any) {
	if s.cfg.Events == "" {
		return
	}
	if fields == nil {
		fields = map[string]any{}
	}
	fields["event"] = kind
	fields["epoch"] = epoch
	fields["node"] = strconv.Itoa(s.cfg.ID)
	b, err := json.Marshal(fields)
	if err != nil {
		log.Printf("event: %v", err)
		return
	}
	res, err := s.eventClient.Post(s.cfg.Events, "application/json", bytes.NewReader(b))
	if err != nil {
		log.Printf("emit %s: %v", kind, err)
		return
	}
	res.Body.Close()
	if res.StatusCode != 200 && res.StatusCode != 204 {
		log.Printf("emit %s: HTTP %d", kind, res.StatusCode)
	}
}

func (s *server) submit(w http.ResponseWriter, r *http.Request) {
	if !s.available(w) {
		return
	}
	var c decision.Command
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&c); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	if !safeID.MatchString(c.Job) || c.Request == "" {
		http.Error(w, "valid job and request IDs required", 400)
		return
	}
	if c.Spec == "" {
		c.Spec = s.spec
	} else {
		var spec bytes.Buffer
		if err := json.Compact(&spec, []byte(c.Spec)); err != nil || spec.String() != s.spec {
			http.Error(w, "job spec differs from generated input", 409)
			return
		}
		c.Spec = s.spec
	}
	c.Kind = "submit"
	c.Epoch = s.active.Load()
	st, err := s.store.Apply(c)
	if err != nil {
		http.Error(w, err.Error(), 409)
		return
	}
	respond(w, 200, st)
}

func (s *server) selectObject(w http.ResponseWriter, r *http.Request) {
	if !s.available(w) {
		return
	}
	var c decision.Command
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&c); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	job := s.store.Local().Job
	if c.Job != "" && c.Job != job {
		http.Error(w, "wrong job", 409)
		return
	}
	c.Job = job
	c.Kind = "select"
	if err := s.validate(c.Job, c.Part, c.Object); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	st, err := s.store.Apply(c)
	if err != nil {
		http.Error(w, err.Error(), 409)
		return
	}
	s.event("selection_reply", c.Epoch, map[string]any{"job": job, "part": c.Part, "attempt": c.Object.Attempt, "object": st.Winners[c.Part]})
	respond(w, 200, st)
}

func (s *server) validate(job string, part int, obj decision.Object) error {
	if !safeID.MatchString(job) || !safeID.MatchString(obj.Attempt) || part < 0 || part >= 3 {
		return fmt.Errorf("invalid selection identifiers")
	}
	return worker.ValidateFinal(s.cfg.Root, worker.Artifact{Job: job, Stage: "bucket", Part: part, Attempt: obj.Attempt, Path: obj.Path, Digest: obj.Digest})
}

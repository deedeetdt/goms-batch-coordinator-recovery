package worker

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type service struct {
	root, dir, id, base string
	client              *http.Client
	// mu protects both epoch observation and the in-memory index of completed
	// immutable attempts; long-running execution and fetches never hold it.
	mu    sync.RWMutex
	epoch uint64
	items map[string]descriptor
	slot  chan struct{}
}

func newService(root, id, base string) (*service, error) {
	if !safeID.MatchString(id) {
		return nil, errors.New("invalid worker identity")
	}
	w := &service{root: filepath.Clean(root), dir: filepath.Join(root, "workers", id), id: id, base: base,
		items: map[string]descriptor{}, slot: make(chan struct{}, 1), client: &http.Client{
			Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}}
	if err := ensureDir(w.dir); err != nil {
		return nil, err
	}
	b, err := os.ReadFile(filepath.Join(w.dir, "epoch"))
	switch {
	case err == nil:
		w.epoch, err = strconv.ParseUint(string(b), 10, 64)
		if err != nil || w.epoch == 0 {
			return nil, errors.New("invalid persisted epoch")
		}
	case !errors.Is(err, os.ErrNotExist):
		return nil, err
	}
	if err := w.loadInventory(); err != nil {
		return nil, err
	}
	return w, nil
}

var errStale = errors.New("stale worker epoch")

func (w *service) observe(epoch uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if epoch < w.epoch {
		return errStale
	}
	if epoch == w.epoch {
		return nil
	}
	if err := writeEpoch(filepath.Join(w.dir, "epoch"), epoch); err != nil {
		return err
	}
	w.epoch = epoch
	return nil
}

func (w *service) advertise(a Artifact) Artifact {
	if a.Stage != "bucket" {
		a.URL = w.base + fetchPath(a)
	}
	return a
}

func jsonReply(rw http.ResponseWriter, v any) {
	rw.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(rw).Encode(v)
}

func parseRequest(rw http.ResponseWriter, r *http.Request, data any) error {
	dec := json.NewDecoder(http.MaxBytesReader(rw, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(data); err != nil {
		return err
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return errors.New("expected one JSON object")
	}
	return nil
}

func (w *service) observed(rw http.ResponseWriter, e uint64) bool {
	if err := w.observe(e); err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, errStale) {
			status = http.StatusConflict
		}
		http.Error(rw, err.Error(), status)
		return false
	}
	return true
}

func (w *service) execute(rw http.ResponseWriter, r *http.Request) {
	var t Task
	if err := parseRequest(rw, r, &t); err != nil {
		http.Error(rw, err.Error(), http.StatusBadRequest)
		return
	}
	if err := validateTask(t); err != nil {
		http.Error(rw, err.Error(), http.StatusBadRequest)
		return
	}
	if !w.observed(rw, t.Epoch) {
		return
	}
	select {
	case w.slot <- struct{}{}:
		defer func() { <-w.slot }()
	case <-r.Context().Done():
		http.Error(rw, "task canceled", http.StatusRequestTimeout)
		return
	}
	// A newer epoch might have arrived while this task waited for the slot.
	if !w.observed(rw, t.Epoch) {
		return
	}
	key := artifactKey(Artifact{Job: t.Job, Stage: t.Stage, Part: t.Part, Attempt: t.Attempt})
	w.mu.RLock()
	d, exists := w.items[key]
	w.mu.RUnlock()
	if exists {
		jsonReply(rw, w.advertise(d.Artifact))
		return
	}
	if err := w.recordStart(t); err != nil {
		http.Error(rw, err.Error(), http.StatusInternalServerError)
		return
	}
	data, err := w.compute(r.Context(), t)
	if err != nil {
		http.Error(rw, err.Error(), http.StatusUnprocessableEntity)
		return
	}
	a, err := w.store(t, data)
	if err != nil {
		http.Error(rw, err.Error(), http.StatusInternalServerError)
		return
	}
	jsonReply(rw, a)
}

func (w *service) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(rw http.ResponseWriter, r *http.Request) { jsonReply(rw, map[string]string{"worker": w.id}) })
	mux.HandleFunc("POST /epoch", func(rw http.ResponseWriter, r *http.Request) {
		var req struct {
			Epoch uint64 `json:"epoch"`
		}
		if err := parseRequest(rw, r, &req); err != nil || req.Epoch == 0 {
			http.Error(rw, "expected positive epoch", http.StatusBadRequest)
			return
		}
		if w.observed(rw, req.Epoch) {
			jsonReply(rw, req)
		}
	})
	mux.HandleFunc("GET /inventory", func(rw http.ResponseWriter, r *http.Request) {
		w.mu.RLock()
		items := make([]Artifact, 0, len(w.items))
		for _, d := range w.items {
			items = append(items, w.advertise(d.Artifact))
		}
		w.mu.RUnlock()
		sort.Slice(items, func(i, j int) bool { return artifactKey(items[i]) < artifactKey(items[j]) })
		jsonReply(rw, items)
	})
	mux.HandleFunc("GET /partition/{worker}/{job}/{stage}/{part}/{attempt}", func(rw http.ResponseWriter, r *http.Request) {
		p, err := strconv.Atoi(r.PathValue("part"))
		a := Artifact{Worker: r.PathValue("worker"), Job: r.PathValue("job"), Stage: r.PathValue("stage"), Attempt: r.PathValue("attempt"), Part: p}
		if err != nil || !validIdentity(a) || a.Worker != w.id || a.Stage == "bucket" || fetchPath(a) != r.URL.EscapedPath() {
			http.NotFound(rw, r)
			return
		}
		w.mu.RLock()
		d, ok := w.items[artifactKey(a)]
		w.mu.RUnlock()
		if !ok {
			http.NotFound(rw, r)
			return
		}
		f, err := os.Open(localPayload(w.dir, a))
		if err != nil {
			http.NotFound(rw, r)
			return
		}
		defer f.Close()
		rw.Header().Set("Content-Type", "application/x-ndjson")
		rw.Header().Set("Content-Length", strconv.FormatInt(d.Bytes, 10))
		_, _ = io.Copy(rw, f)
	})
	mux.HandleFunc("POST /execute", w.execute)
	return mux
}

// Serve runs one worker with its own local disk. Only a loopback listener is
// permitted. Its advertised intermediate URLs follow the active listener so
// restoring a worker on a different port refreshes its inventory URLs.
func Serve(root, id, addr string) error {
	if strings.TrimSpace(root) == "" || !loopback(addr) {
		return errors.New("worker requires a root and a loopback host:port")
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	defer ln.Close()
	return serveListener(root, id, ln)
}

func serveListener(root, id string, ln net.Listener) error {
	w, err := newService(root, id, "http://"+ln.Addr().String())
	if err != nil {
		return fmt.Errorf("restore worker %s: %w", id, err)
	}
	srv := http.Server{Handler: w.handler(), ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 90 * time.Second, IdleTimeout: 30 * time.Second}
	return srv.Serve(ln)
}

package worker

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
)

type Artifact struct {
	Job     string `json:"job"`
	Stage   string `json:"stage"`
	Attempt string `json:"attempt"`
	Worker  string `json:"worker"`
	URL     string `json:"url"`
	Path    string `json:"path"`
	Digest  string `json:"digest"`
	Part    int    `json:"part"`
}

type Task struct {
	Job     string     `json:"job"`
	Stage   string     `json:"stage"`
	Attempt string     `json:"attempt"`
	Epoch   uint64     `json:"epoch"`
	Part    int        `json:"part"`
	Inputs  []Artifact `json:"inputs"`
}

type descriptor struct {
	Artifact Artifact `json:"artifact"`
	Bytes    int64    `json:"bytes"`
}

var safeID = regexp.MustCompile(`^[A-Za-z0-9_-][A-Za-z0-9_.-]{0,127}$`)

func validPart(p int) bool     { return p >= 0 && p < Partitions }
func validStage(s string) bool { return s == "map" || s == "reduce" || s == "bucket" }

func validIdentity(a Artifact) bool {
	return safeID.MatchString(a.Job) && safeID.MatchString(a.Attempt) && safeID.MatchString(a.Worker) && validPart(a.Part) && validStage(a.Stage)
}

func objectPath(a Artifact) string {
	return filepath.Join("objects", a.Job, strconv.Itoa(a.Part), a.Attempt, "result.jsonl")
}

func artifactKey(a Artifact) string {
	return filepath.Join(a.Job, a.Stage, strconv.Itoa(a.Part), a.Attempt)
}

func fetchPath(a Artifact) string {
	return "/partition/" + a.Worker + "/" + filepath.ToSlash(artifactKey(a))
}

func localPayload(dir string, a Artifact) string {
	return filepath.Join(dir, "data", artifactKey(a)+".jsonl")
}

func inventoryPath(dir string, a Artifact) string {
	return filepath.Join(dir, "inventory", artifactKey(a)+".json")
}

func ensureDir(dir string) error {
	dir = filepath.Clean(dir)
	info, err := os.Stat(dir)
	if err == nil {
		if !info.IsDir() {
			return fmt.Errorf("%s is not a directory", dir)
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	parent := filepath.Dir(dir)
	if err := ensureDir(parent); err != nil {
		return err
	}
	if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	return syncDir(parent)
}

func syncDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func writeSynced(f *os.File, data []byte) error {
	_, err := f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	closed := f.Close()
	if err != nil {
		return err
	}
	return closed
}

func newSyncedFile(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	return writeSynced(f, data)
}

// Publish a flushed file by linking it at a previously absent name. A retry
// with the same bytes succeeds; different bytes may never replace them.
func publish(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := ensureDir(dir); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".partial-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err := writeSynced(f, data); err != nil {
		return err
	}
	if err := os.Link(f.Name(), path); err != nil {
		if !errors.Is(err, os.ErrExist) {
			return err
		}
		existing, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if !bytes.Equal(existing, data) {
			return errors.New("immutable attempt already has different contents")
		}
	}
	return syncDir(dir)
}

func writeEpoch(path string, epoch uint64) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".epoch-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err := writeSynced(f, []byte(strconv.FormatUint(epoch, 10))); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), path); err != nil {
		return err
	}
	return syncDir(dir)
}

func (w *service) store(t Task, data []byte) (Artifact, error) {
	a := Artifact{Job: t.Job, Stage: t.Stage, Attempt: t.Attempt, Part: t.Part, Worker: w.id, Digest: digest(data)}
	path := localPayload(w.dir, a)
	if a.Stage == "bucket" {
		a.Path = objectPath(a)
		path = filepath.Join(w.root, a.Path)
	}
	d := descriptor{Artifact: a, Bytes: int64(len(data))}
	marker, err := json.Marshal(d)
	if err != nil {
		return Artifact{}, err
	}
	if err := publish(path, data); err != nil {
		return Artifact{}, err
	}
	if a.Stage == "bucket" {
		if err := publish(filepath.Join(filepath.Dir(path), "complete.json"), marker); err != nil {
			return Artifact{}, err
		}
	}
	if err := publish(inventoryPath(w.dir, a), marker); err != nil {
		return Artifact{}, err
	}
	w.mu.Lock()
	w.items[artifactKey(a)] = d
	w.mu.Unlock()
	return w.advertise(a), nil
}

func readDescriptor(path string) (d descriptor, err error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return d, err
	}
	if err := json.Unmarshal(b, &d); err != nil {
		return d, err
	}
	if !validIdentity(d.Artifact) || d.Bytes < 0 {
		return d, errors.New("invalid completion descriptor")
	}
	return d, nil
}

func verifyBytes(path string, d descriptor) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return err
	}
	if n != d.Bytes || hex.EncodeToString(h.Sum(nil)) != d.Artifact.Digest {
		return errors.New("object length or digest mismatch")
	}
	return nil
}

// ValidateFinal checks the shared completion descriptor, canonical identity,
// length, and digest before a coordinator selects or reads an object.
func ValidateFinal(root string, a Artifact) error {
	if !safeID.MatchString(a.Job) || !safeID.MatchString(a.Attempt) || !validPart(a.Part) || a.Stage != "bucket" || a.Path != objectPath(a) || a.URL != "" {
		return errors.New("invalid final artifact identity or path")
	}
	path := filepath.Join(root, a.Path)
	d, err := readDescriptor(filepath.Join(filepath.Dir(path), "complete.json"))
	if err != nil {
		return err
	}
	if a.Worker == "" {
		a.Worker = d.Artifact.Worker
	}
	if d.Artifact != a {
		return errors.New("final artifact differs from completion descriptor")
	}
	return verifyBytes(path, d)
}

func (w *service) loadInventory() error {
	dir := filepath.Join(w.dir, "inventory")
	if err := ensureDir(dir); err != nil {
		return err
	}
	return filepath.WalkDir(dir, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			return nil
		}
		d, err := readDescriptor(path)
		if err != nil {
			return err
		}
		a := d.Artifact
		if a.Worker != w.id || path != inventoryPath(w.dir, a) || a.URL != "" {
			return errors.New("invalid inventory identity")
		}
		if a.Stage == "bucket" {
			if err := ValidateFinal(w.root, a); err != nil {
				return err
			}
		} else {
			if a.Path != "" {
				return errors.New("invalid intermediate path")
			}
			if err := verifyBytes(localPayload(w.dir, a), d); err != nil {
				return err
			}
		}
		w.items[artifactKey(a)] = d
		return nil
	})
}

// The experiment supervisor reads this audit trail after stopping the workers.
// Counting compute entries includes failed computation but excludes rejected
// dispatches and retries answered from the completed-attempt cache.
func (w *service) recordStart(t Task) error {
	f, err := os.OpenFile(filepath.Join(w.dir, "executions.jsonl"), os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0600)
	if err != nil {
		return err
	}
	entry := struct {
		Job     string `json:"job"`
		Stage   string `json:"stage"`
		Part    int    `json:"part"`
		Attempt string `json:"attempt"`
		Epoch   uint64 `json:"epoch"`
	}{t.Job, t.Stage, t.Part, t.Attempt, t.Epoch}
	err = json.NewEncoder(f).Encode(entry)
	closeErr := f.Close()
	if err != nil {
		return err
	}
	return closeErr
}

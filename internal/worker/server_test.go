package worker

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// Child workers inherit only their listener and test settings; all shuffle
// traffic still traverses HTTP and each child opens only its own worker disk.
func TestWorkerChild(t *testing.T) {
	id := os.Getenv("BATCHLAB_WORKER_TEST_ID")
	if id == "" {
		return
	}
	fd := os.NewFile(3, "listener")
	ln, err := net.FileListener(fd)
	if err != nil {
		t.Fatal(err)
	}
	_ = fd.Close()
	defer ln.Close()
	t.Fatal(serveListener(os.Getenv("BATCHLAB_WORKER_TEST_ROOT"), id, ln))
}

type child struct {
	url string
	cmd *exec.Cmd
}

var testHTTP = &http.Client{Timeout: 2 * time.Second}

func start(t *testing.T, root, id string) *child {
	t.Helper()
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	fd, err := ln.File()
	if err != nil {
		t.Fatal(err)
	}
	defer fd.Close()
	cmd := exec.Command(os.Args[0], "-test.run=^TestWorkerChild$")
	cmd.Env = append(os.Environ(), "BATCHLAB_WORKER_TEST_ID="+id, "BATCHLAB_WORKER_TEST_ROOT="+root)
	cmd.ExtraFiles = []*os.File{fd}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	c := &child{"http://" + ln.Addr().String(), cmd}
	t.Cleanup(c.stop)
	until := time.Now().Add(5 * time.Second)
	for {
		r, err := testHTTP.Get(c.url + "/health")
		if err == nil {
			r.Body.Close()
			if r.StatusCode == 200 {
				return c
			}
		}
		if time.Now().After(until) {
			t.Fatal("worker startup timed out")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (c *child) stop() {
	if c.cmd == nil {
		return
	}
	_ = c.cmd.Process.Kill()
	_ = c.cmd.Wait()
	c.cmd = nil
}

func rpc(t *testing.T, method, url string, input, output any, want int) {
	t.Helper()
	b, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(method, url, bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	r, err := testHTTP.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	if r.StatusCode != want {
		msg, _ := io.ReadAll(r.Body)
		t.Fatalf("%s %s: got %d, want %d: %s", method, url, r.StatusCode, want, msg)
	}
	if output != nil {
		if err := json.NewDecoder(r.Body).Decode(output); err != nil {
			t.Fatal(err)
		}
	}
}

func TestThreeWorkerShuffleRestartAndFencing(t *testing.T) {
	root := t.TempDir()
	if err := Generate(root, 42, 3500); err != nil {
		t.Fatal(err)
	}
	peers := make([]*child, Partitions)
	maps := make([]Artifact, Partitions)
	for p := range peers {
		peers[p] = start(t, root, fmt.Sprintf("w%d", p))
		task := Task{Job: "job", Stage: "map", Attempt: fmt.Sprintf("first-%d", p), Epoch: 6, Part: p}
		rpc(t, "POST", peers[p].url+"/execute", task, &maps[p], 200)
		if maps[p].Path != "" || !validFetch(maps[p]) {
			t.Fatalf("invalid intermediate descriptor: %+v", maps[p])
		}
	}
	rpc(t, "POST", peers[0].url+"/epoch", map[string]int{"epoch": 7}, nil, 200)
	stale := Task{Job: "job", Stage: "map", Attempt: "delayed", Epoch: 6, Part: 0}
	rpc(t, "POST", peers[0].url+"/execute", stale, nil, http.StatusConflict)
	// A worker that has not observed 7 can still finish a redundant attempt.
	rpc(t, "POST", peers[1].url+"/execute", stale, nil, 200)
	task := Task{Job: "job", Stage: "reduce", Attempt: "retry", Epoch: 7, Part: 0, Inputs: maps}
	peers[0].stop()
	if r, err := testHTTP.Get(maps[0].URL); err == nil {
		r.Body.Close()
		t.Fatal("dead worker still serves its intermediate")
	}
	rpc(t, "POST", peers[1].url+"/execute", task, nil, http.StatusUnprocessableEntity)
	peers[0] = start(t, root, "w0")
	rpc(t, "POST", peers[0].url+"/execute", stale, nil, http.StatusConflict)
	var inventory []Artifact
	rpc(t, "GET", peers[0].url+"/inventory", nil, &inventory, 200)
	if len(inventory) != 1 || inventory[0].Digest != maps[0].Digest || inventory[0].URL != peers[0].url+fetchPath(maps[0]) {
		t.Fatalf("bad restart inventory: %+v", inventory)
	}
	maps[0] = inventory[0]

	bad := task
	bad.Inputs = []Artifact{maps[0], maps[1], maps[1]}
	rpc(t, "POST", peers[1].url+"/execute", bad, nil, http.StatusBadRequest)
	bad.Inputs = append([]Artifact(nil), maps...)
	bad.Inputs[0].Digest = digest([]byte("bad"))
	rpc(t, "POST", peers[1].url+"/execute", bad, nil, http.StatusUnprocessableEntity)
	var surviving []Artifact
	rpc(t, "GET", peers[1].url+"/inventory", nil, &surviving, 200)
	for _, a := range surviving {
		if a.Stage == "reduce" {
			t.Fatal("incomplete reduce became eligible")
		}
	}

	reduces := make([]Artifact, Partitions)
	for p := range peers {
		task := Task{Job: "job", Stage: "reduce", Part: p, Attempt: fmt.Sprintf("reduce-%d", p), Epoch: 7, Inputs: maps}
		rpc(t, "POST", peers[(p+1)%Partitions].url+"/execute", task, &reduces[p], 200)
	}
	ref, err := Reference(root)
	if err != nil {
		t.Fatal(err)
	}
	for p := range peers {
		task := Task{Job: "job", Stage: "bucket", Part: p, Attempt: fmt.Sprintf("bucket-%d", p), Epoch: 7, Inputs: reduces}
		var a, retry Artifact
		rpc(t, "POST", peers[p].url+"/execute", task, &a, 200)
		rpc(t, "POST", peers[p].url+"/execute", task, &retry, 200)
		if retry != a || a.URL != "" {
			t.Fatalf("bad final retry: %+v, %+v", a, retry)
		}
		if err := ValidateFinal(root, a); err != nil {
			t.Fatal(err)
		}
		if got := read(t, filepath.Join(root, a.Path)); !bytes.Equal(ref[p], got) {
			t.Fatalf("partition %d disagrees with oracle", p)
		}
		trail := read(t, filepath.Join(root, "workers", a.Worker, "executions.jsonl"))
		starts := 0
		err := lines(bytes.NewReader(trail), func(b []byte) error {
			var entry Task
			if err := json.Unmarshal(b, &entry); err != nil {
				return err
			}
			if entry.Attempt == task.Attempt && entry.Job == task.Job && entry.Part == task.Part && entry.Stage == task.Stage && entry.Epoch == task.Epoch {
				starts++
			}
			return nil
		})
		if err != nil || starts != 1 {
			t.Fatalf("cached retry counted as execution: starts=%d, err=%v", starts, err)
		}
	}
}

func TestInvalidListenerOrAncestor(t *testing.T) {
	for _, addr := range []string{"0.0.0.0:0", "example.com:80", "missing-port", "127.0.0.1:-5"} {
		if err := Serve(t.TempDir(), "w", addr); err == nil {
			t.Fatal("invalid listener accepted")
		}
	}
	tk := Task{Job: "../outside", Stage: "map", Epoch: 1, Attempt: "attempt", Part: 0}
	if err := validateTask(tk); err == nil {
		t.Fatal("invalid job accepted")
	}
	tk.Job = "job"
	tk.Part = Partitions
	if err := validateTask(tk); err == nil {
		t.Fatal("unknown partition accepted")
	}
}

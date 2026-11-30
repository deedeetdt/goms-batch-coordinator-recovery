package worker

import (
	"bytes"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestImmutablePublicationUnderRace(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "same-name")
	var wg sync.WaitGroup
	var ok [12]bool
	for i := range ok {
		wg.Add(1)
		go func() { defer wg.Done(); ok[i] = publish(path, []byte{byte(i)}) == nil }()
	}
	wg.Wait()
	data := read(t, path)
	n := 0
	for i, won := range ok {
		if won {
			n++
			if !bytes.Equal(data, []byte{byte(i)}) {
				t.Fatalf("winner %d was overwritten", i)
			}
		}
	}
	if n != 1 {
		t.Fatalf("%d winners", n)
	}
	if err := publish(path, data); err != nil {
		t.Fatal(err)
	}
}

func TestIncompletePublicationAndIntegrity(t *testing.T) {
	root := t.TempDir()
	w, err := newService(root, "w1", "http://127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	task := Task{Job: "job", Stage: "bucket", Part: 1, Attempt: "first", Epoch: 1}
	a := Artifact{Job: task.Job, Stage: task.Stage, Part: task.Part, Attempt: task.Attempt, Worker: w.id, Digest: digest(nil)}
	a.Path = objectPath(a)
	dataPath := filepath.Join(root, a.Path)
	// Process dies after syncing the payload, before publishing its descriptor.
	if err := publish(dataPath, nil); err != nil {
		t.Fatal(err)
	}
	if err := ValidateFinal(root, a); err == nil {
		t.Fatal("incomplete object eligible")
	}
	w, err = newService(root, "w1", "http://127.0.0.1:2")
	if err != nil || len(w.items) != 0 {
		t.Fatalf("incomplete attempt inventoried: %v", err)
	}
	first, err := w.store(task, nil)
	if err != nil {
		t.Fatal(err)
	}
	task.Attempt = "second"
	second, err := w.store(task, []byte("second"))
	if err != nil {
		t.Fatal(err)
	}
	if first.Path == second.Path {
		t.Fatal("different attempts share an object")
	}
	for _, x := range []Artifact{first, second} {
		if err := ValidateFinal(root, x); err != nil {
			t.Fatal(err)
		}
	}
	first.Worker = "" // The committed manifest can omit the writer identity.
	if err := ValidateFinal(root, first); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*Artifact){
		func(a *Artifact) { a.Job = "../" }, func(a *Artifact) { a.Worker = "other" }, func(a *Artifact) { a.Digest = digest([]byte("wrong")) }, func(a *Artifact) { a.Path = "../elsewhere" },
	} {
		bad := first
		mutate(&bad)
		if err := ValidateFinal(root, bad); err == nil {
			t.Fatal("accepted modified descriptor")
		}
	}
	if err := os.WriteFile(dataPath, []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ValidateFinal(root, first); err == nil {
		t.Fatal("accepted corrupt bytes")
	}
}

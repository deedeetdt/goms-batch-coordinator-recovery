package worker

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func read(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func write(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestGeneratedInputIsDeterministicAndImmutable(t *testing.T) {
	a, b, c := t.TempDir(), t.TempDir(), t.TempDir()
	for _, dir := range []string{a, b, a} {
		if err := Generate(dir, 42, 155); err != nil {
			t.Fatal(err)
		}
	}
	if err := Generate(c, 43, 155); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < Partitions; i++ {
		get := func(dir string) []byte { return read(t, shardPath(filepath.Join(dir, "input"), i)) }
		if !bytes.Equal(get(a), get(b)) {
			t.Fatal("same seed produced different input")
		}
		if bytes.Equal(get(a), get(c)) {
			t.Fatal("different seeds produced identical input shard")
		}
	}
	if err := Generate(a, 99, 155); err == nil {
		t.Fatal("replaced immutable input")
	}
	if !bytes.Equal(read(t, filepath.Join(a, "input", "spec.json")), read(t, filepath.Join(b, "input", "spec.json"))) {
		t.Fatal("spec changed")
	}
	if err := Generate(c, 43, -1); err == nil {
		t.Fatal("negative row count accepted")
	}
}

func TestReferenceBoundariesAndOrder(t *testing.T) {
	dir := t.TempDir()
	var input []record
	for _, pair := range []struct {
		name string
		n, e int
	}{
		{"/zero", 1, 0}, {"/low", 101, 1}, {"/one", 100, 1}, {"/five", 20, 1}, {"/all", 1, 1},
	} {
		for n := 0; n < pair.n; n++ {
			status := 499
			if n < pair.e {
				status = 599
			}
			input = append(input, record{pair.name, status})
		}
	}
	expected := []string{
		`{"bucket":"0%","count":1,"errors":0,"members":[{"endpoint":"/zero","count":1,"errors":0}]}` + "\n" +
			`{"bucket":"[5,100%]","count":21,"errors":2,"members":[{"endpoint":"/all","count":1,"errors":1},{"endpoint":"/five","count":20,"errors":1}]}` + "\n",
		`{"bucket":"(0,1%)","count":101,"errors":1,"members":[{"endpoint":"/low","count":101,"errors":1}]}` + "\n",
		`{"bucket":"[1,5%)","count":100,"errors":1,"members":[{"endpoint":"/one","count":100,"errors":1}]}` + "\n",
	}
	for pass := 0; pass < 2; pass++ {
		var shards [Partitions]bytes.Buffer
		for i, r := range input {
			if err := json.NewEncoder(&shards[i%Partitions]).Encode(r); err != nil {
				t.Fatal(err)
			}
		}
		for p := range shards {
			write(t, shardPath(filepath.Join(dir, "input"), p), shards[p].Bytes())
		}
		got, err := Reference(dir)
		if err != nil {
			t.Fatal(err)
		}
		for p := range got {
			if string(got[p]) != expected[p] {
				t.Fatalf("partition %d:\n%s\nwant:\n%s", p, got[p], expected[p])
			}
		}
		slices.Reverse(input)
	}
}

func TestEmptyAndMalformedInput(t *testing.T) {
	dir := t.TempDir()
	if err := Generate(dir, 0, 0); err != nil {
		t.Fatal(err)
	}
	output, err := Reference(dir)
	if err != nil || len(output) != Partitions {
		t.Fatalf("empty result: %v, %v", output, err)
	}
	for p := range output {
		if len(output[p]) != 0 {
			t.Errorf("nonempty partition %d", p)
		}
	}
	bad := []string{`{"endpoint":"/"}`, `{"status":200}`, `{"endpoint":"/","status":99}`, `{"endpoint":"/","status":600}`, `{"endpoint":"/","status":"200"}`, "null", "bad", ""}
	for i, line := range bad {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			write(t, shardPath(filepath.Join(dir, "input"), 0), []byte(line+"\n"))
			if _, err := Reference(dir); err == nil || !strings.Contains(err.Error(), "line 1") {
				t.Fatalf("expected malformed line rejection, got %v", err)
			}
		})
	}
}

// Package worker implements the three-partition access-log workload and the
// worker RPC used by all coordinator variants. Each input/N.jsonl shard is
// UTF-8 JSON lines with a nonempty endpoint and integer HTTP status 100..599.
// Map emits endpoint/error pairs. Reduce groups by endpoint, assigning it by
// 32-bit FNV-1a of its UTF-8 bytes modulo three. Only 500..599 count as errors.
// Bucket index 0,1,2,3 denotes 0%, (0,1%), [1,5%), [5,100%] respectively.
// Final partition = bucket index modulo three. Each nonempty bucket is one
// JSON line: bucket label, total count/errors, and members (endpoint/count/
// errors) in bytewise endpoint order. Lines are in increasing bucket order.
// Encoding uses Go encoding/json compact UTF-8 and LF, including the final LF.
// Empty partitions have zero bytes. All comparisons use integer arithmetic.
package worker

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"unicode/utf8"
)

const Partitions = 3

var bucketLabels = [...]string{"0%", "(0,1%)", "[1,5%)", "[5,100%]"}

type record struct {
	Endpoint string `json:"endpoint"`
	Status   int    `json:"status"`
}

type mapped struct {
	Endpoint string `json:"endpoint"`
	Error    bool   `json:"error"`
}

type counts struct {
	Endpoint string `json:"endpoint"`
	Count    int64  `json:"count"`
	Errors   int64  `json:"errors"`
}

type bucket struct {
	Bucket  string   `json:"bucket"`
	Count   int64    `json:"count"`
	Errors  int64    `json:"errors"`
	Members []counts `json:"members"`
}

type inputSpec struct {
	Schema     string `json:"schema"`
	Seed       int64  `json:"seed"`
	Rows       int    `json:"rows"`
	Partitions int    `json:"partitions"`
	Digest     string `json:"digest"`
}

func shardPath(dir string, part int) string {
	return filepath.Join(dir, fmt.Sprintf("%d.jsonl", part))
}

func digest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// Generate atomically publishes an immutable input directory. An identical
// invocation against the same directory is idempotent. Its input digest hashes
// the concatenation of the three raw 32-byte SHA-256 shard digests in order.
func Generate(root string, seed int64, rows int) error {
	if rows < 0 {
		return errors.New("rows must be nonnegative")
	}
	if err := ensureDir(root); err != nil {
		return err
	}
	staging, err := os.MkdirTemp(root, ".generating-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(staging)
	rng := rand.New(rand.NewSource(seed))
	shards := make([]bytes.Buffer, Partitions)
	for i := 0; i < rows; i++ {
		n := rng.Intn(36)
		status := 200
		draw := rng.Intn(1000)
		if draw < [...]int{0, 5, 30, 150}[n%4] {
			status = 500 + rng.Intn(10)
		} else if draw > 900 {
			status = 404
		}
		r := record{Endpoint: fmt.Sprintf("/api/%02d", n), Status: status}
		if err := json.NewEncoder(&shards[i%Partitions]).Encode(r); err != nil {
			return err
		}
	}
	h := sha256.New()
	for i := range shards {
		b := shards[i].Bytes()
		sum := sha256.Sum256(b)
		h.Write(sum[:])
		if err := newSyncedFile(shardPath(staging, i), b); err != nil {
			return err
		}
	}
	spec := inputSpec{"access-log/v1", seed, rows, Partitions, hex.EncodeToString(h.Sum(nil))}
	b, err := json.Marshal(spec)
	if err != nil {
		return err
	}
	if err := newSyncedFile(filepath.Join(staging, "spec.json"), b); err != nil {
		return err
	}
	if err := syncDir(staging); err != nil {
		return err
	}
	input := filepath.Join(root, "input")
	if err := os.Rename(staging, input); err != nil {
		prior, readErr := os.ReadFile(filepath.Join(input, "spec.json"))
		if readErr != nil || !bytes.Equal(prior, b) {
			return fmt.Errorf("publish immutable input: %w", err)
		}
		for i := range shards {
			priorShard, readErr := os.ReadFile(shardPath(input, i))
			if readErr != nil || !bytes.Equal(priorShard, shards[i].Bytes()) {
				return fmt.Errorf("existing input shard %d differs", i)
			}
		}
	}
	return syncDir(root)
}

func lines(r io.Reader, visit func([]byte) error) error {
	s := bufio.NewScanner(r)
	s.Buffer(make([]byte, 4096), 1<<20)
	for i := 1; s.Scan(); i++ {
		if err := visit(s.Bytes()); err != nil {
			return fmt.Errorf("line %d: %w", i, err)
		}
	}
	return s.Err()
}

func readShard(root string, part int, visit func(record) error) error {
	f, err := os.Open(shardPath(filepath.Join(root, "input"), part))
	if err != nil {
		return err
	}
	defer f.Close()
	return lines(f, func(line []byte) error {
		var row record
		if !utf8.Valid(line) {
			return errors.New("invalid UTF-8")
		}
		if err := json.Unmarshal(line, &row); err != nil {
			return err
		}
		if row.Endpoint == "" || row.Status < 100 || row.Status > 599 {
			return errors.New("invalid endpoint or HTTP status")
		}
		return visit(row)
	})
}

func endpointPartition(s string) int {
	h := fnv.New32a()
	h.Write([]byte(s))
	return int(h.Sum32() % Partitions)
}

// ceil(total/divisor) permits exact comparisons even near the int64 limit.
func cutoff(total, divisor int64) int64 {
	q := total / divisor
	if total%divisor > 0 {
		q++
	}
	return q
}

func bucketIndex(c counts) int {
	switch {
	case c.Errors == 0:
		return 0
	case c.Errors < cutoff(c.Count, 100):
		return 1
	case c.Errors < cutoff(c.Count, 20):
		return 2
	default:
		return 3
	}
}

// Reference directly counts the raw logs, ignoring worker artifacts and stage
// functions. It independently tests boundaries via floor((total-1)/divisor).
func Reference(root string) ([][]byte, error) {
	total := map[string]int64{}
	failures := map[string]int64{}
	for p := 0; p < Partitions; p++ {
		err := readShard(root, p, func(r record) error {
			total[r.Endpoint]++
			if r.Status >= 500 {
				failures[r.Endpoint]++
			}
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("reference shard %d: %w", p, err)
		}
	}
	result := make([][]byte, Partitions)
	var groups [4][]string
	for name, n := range total {
		e := failures[name]
		index := 3
		switch {
		case e == 0:
			index = 0
		case e <= (n-1)/100:
			index = 1
		case e <= (n-1)/20:
			index = 2
		}
		groups[index] = append(groups[index], name)
	}
	for i, names := range groups {
		if len(names) == 0 {
			continue
		}
		sort.Strings(names)
		row := bucket{Bucket: bucketLabels[i]}
		for _, name := range names {
			row.Count += total[name]
			row.Errors += failures[name]
			row.Members = append(row.Members, counts{name, total[name], failures[name]})
		}
		line, err := json.Marshal(row)
		if err != nil {
			return nil, err
		}
		result[i%Partitions] = append(result[i%Partitions], append(line, '\n')...)
	}
	return result, nil
}

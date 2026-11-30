package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
)

func loopback(addr string) bool {
	host, port, err := net.SplitHostPort(addr)
	n, portErr := strconv.Atoi(port)
	if err != nil || portErr != nil || n < 0 || n > 65535 {
		return false
	}
	return net.ParseIP(host).IsLoopback() || host == "localhost"
}

func validFetch(a Artifact) bool {
	u, err := url.Parse(a.URL)
	if err != nil || u.Scheme != "http" || !loopback(u.Host) || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.EscapedPath() != fetchPath(a) {
		return false
	}
	hash, err := hex.DecodeString(a.Digest)
	return err == nil && len(hash) == sha256.Size && a.Path == ""
}

func validateTask(t Task) error {
	if !safeID.MatchString(t.Job) || !safeID.MatchString(t.Attempt) || !validPart(t.Part) || !validStage(t.Stage) || t.Epoch == 0 {
		return errors.New("invalid job, stage, attempt, epoch or partition")
	}
	if t.Stage == "map" {
		if len(t.Inputs) != 0 {
			return errors.New("map takes no worker inputs")
		}
		return nil
	}
	predecessor := "map"
	if t.Stage == "bucket" {
		predecessor = "reduce"
	}
	if len(t.Inputs) != Partitions {
		return fmt.Errorf("%s needs all %d predecessor partitions", t.Stage, Partitions)
	}
	var seen [Partitions]bool
	for _, a := range t.Inputs {
		if !validIdentity(a) || a.Job != t.Job || a.Stage != predecessor || seen[a.Part] || !validFetch(a) {
			return errors.New("invalid or duplicate predecessor")
		}
		seen[a.Part] = true
	}
	return nil
}

func (w *service) fetch(ctx context.Context, a Artifact, visit func([]byte) error) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.URL, nil)
	if err != nil {
		return err
	}
	r, err := w.client.Do(req)
	if err != nil {
		return err
	}
	defer r.Body.Close()
	if r.StatusCode != http.StatusOK {
		return fmt.Errorf("fetch %s: HTTP %d", artifactKey(a), r.StatusCode)
	}
	h := sha256.New()
	if err := lines(io.TeeReader(r.Body, h), visit); err != nil {
		return err
	}
	if hex.EncodeToString(h.Sum(nil)) != a.Digest {
		return errors.New("fetched partition digest mismatch")
	}
	return nil
}

func (w *service) compute(ctx context.Context, t Task) ([]byte, error) {
	var out bytes.Buffer
	enc := json.NewEncoder(&out)
	if t.Stage == "map" {
		err := readShard(w.root, t.Part, func(r record) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			return enc.Encode(mapped{r.Endpoint, r.Status >= 500 && r.Status <= 599})
		})
		return out.Bytes(), err
	}

	if t.Stage == "reduce" {
		sums := map[string]counts{}
		for _, a := range t.Inputs {
			err := w.fetch(ctx, a, func(line []byte) error {
				var row mapped
				if err := json.Unmarshal(line, &row); err != nil {
					return err
				}
				if row.Endpoint == "" {
					return errors.New("empty mapped endpoint")
				}
				if endpointPartition(row.Endpoint) != t.Part {
					return nil
				}
				c := sums[row.Endpoint]
				c.Endpoint = row.Endpoint
				c.Count++
				if row.Error {
					c.Errors++
				}
				sums[row.Endpoint] = c
				return nil
			})
			if err != nil {
				return nil, err
			}
		}
		keys := make([]string, 0, len(sums))
		for endpoint := range sums {
			keys = append(keys, endpoint)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if err := enc.Encode(sums[k]); err != nil {
				return nil, err
			}
		}
		return out.Bytes(), nil
	}

	var groups [4]bucket
	for _, a := range t.Inputs {
		err := w.fetch(ctx, a, func(line []byte) error {
			var c counts
			if err := json.Unmarshal(line, &c); err != nil {
				return err
			}
			if c.Endpoint == "" || c.Count < 1 || c.Errors < 0 || c.Errors > c.Count || endpointPartition(c.Endpoint) != a.Part {
				return errors.New("invalid reduced endpoint totals")
			}
			i := bucketIndex(c)
			if i%Partitions != t.Part {
				return nil
			}
			b := &groups[i]
			b.Bucket = bucketLabels[i]
			b.Count += c.Count
			b.Errors += c.Errors
			b.Members = append(b.Members, c)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	for _, b := range groups {
		if len(b.Members) == 0 {
			continue
		}
		sort.Slice(b.Members, func(i, j int) bool { return b.Members[i].Endpoint < b.Members[j].Endpoint })
		if err := enc.Encode(b); err != nil {
			return nil, err
		}
	}
	return out.Bytes(), nil
}

// batchlab runs local worker, coordinator, or client operations for the experiment.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/deedeetdt/goms-batch-coordinator-recovery/internal/coordinator"
	"github.com/deedeetdt/goms-batch-coordinator-recovery/internal/worker"
)

const usage = `batchlab — batch coordinator recovery experiments

Usage: batchlab <command> [flags]
  generate     Generate three input shards (--root, --seed, --rows)
  reference    Write expected output partitions (--root, --out)
  worker       Serve intermediate partitions (--root, --addr, --id)
  coordinator  Schedule work (--mode A|B|C, --root, --addr, --workers)
  submit       Submit or retry a job (--addr, --request, --job)
  result       Read the authoritative job and manifest (--addr)
  version      Print the development version
  help         Show this message

Run batchlab <command> -h for the command's options.
`

func addresses(s string) ([]string, error) {
	var out []string
	for _, entry := range strings.Split(s, ",") {
		addr := strings.TrimSpace(entry)
		if !loopback(addr) {
			return nil, fmt.Errorf("expected loopback host:port, got %q", addr)
		}
		out = append(out, addr)
	}
	if len(out) != 3 || out[0] == out[1] || out[0] == out[2] || out[1] == out[2] {
		return nil, errors.New("expected three distinct addresses")
	}
	return out, nil
}
func loopback(addr string) bool {
	host, port, err := net.SplitHostPort(addr)
	return err == nil && port != "" && (host == "localhost" || net.ParseIP(host).IsLoopback())
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stdout, usage)
		return 0
	}
	cmd := args[0]
	if cmd == "help" || cmd == "-h" || cmd == "--help" || cmd == "version" || cmd == "--version" {
		if len(args) != 1 {
			fmt.Fprintln(stderr, "unexpected extra argument")
			return 2
		}
		if cmd == "version" || cmd == "--version" {
			fmt.Fprintln(stdout, "batchlab dev")
		} else {
			fmt.Fprint(stdout, usage)
		}
		return 0
	}
	f := flag.NewFlagSet(cmd, flag.ContinueOnError)
	f.SetOutput(stderr)
	var root, addr, id, mode, peers, workers, events, out, request, job string
	var seed int64
	var rows, node, timeout int
	var generation uint64
	switch cmd {
	case "generate", "reference", "worker", "coordinator":
		f.StringVar(&root, "root", "", "experiment directory")
	case "submit", "result":
	default:
		fmt.Fprintf(stderr, "unknown command %q; run batchlab help\n", cmd)
		return 2
	}
	switch cmd {
	case "generate":
		f.Int64Var(&seed, "seed", 1, "input generation seed")
		f.IntVar(&rows, "rows", 120, "record count")
	case "reference":
		f.StringVar(&out, "out", "", "oracle output directory")
	case "worker":
		f.StringVar(&id, "id", "", "worker identifier")
		f.StringVar(&addr, "addr", "", "listener host:port")
	case "coordinator":
		f.StringVar(&mode, "mode", "B", "A memory, B WAL, or C Raft")
		f.IntVar(&node, "id", 0, "replica index")
		f.StringVar(&addr, "addr", "", "HTTP listener host:port")
		f.StringVar(&workers, "workers", "", "three comma-separated worker addresses")
		f.StringVar(&peers, "raft-peers", "", "three comma-separated Raft addresses")
		f.IntVar(&timeout, "timeout-ms", 200, "Raft heartbeat/election timeout (ms)")
		f.Uint64Var(&generation, "generation", 1, "supervisor generation for baseline reruns")
		f.StringVar(&events, "events", "", "supervisor event receiver URL")
	case "submit", "result":
		f.StringVar(&addr, "addr", "", "current coordinator HTTP host:port")
		if cmd == "submit" {
			f.StringVar(&request, "request", "", "stable client request identifier")
			f.StringVar(&job, "job", "", "candidate job identifier")
		}
	}
	err := f.Parse(args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		return 2
	}
	usageError := func(msg string) int { fmt.Fprintln(stderr, msg); return 2 }
	if f.NArg() != 0 {
		return usageError("unexpected positional arguments")
	}
	if cmd != "submit" && cmd != "result" && root == "" {
		return usageError("--root is required")
	}
	if cmd != "generate" && cmd != "reference" && !loopback(addr) {
		return usageError("--addr requires a loopback host:port")
	}
	switch cmd {
	case "generate":
		if rows < 0 {
			return usageError("--rows must be nonnegative")
		}
		err = worker.Generate(root, seed, rows)
	case "reference":
		if out == "" {
			return usageError("--out is required")
		}
		var parts [][]byte
		parts, err = worker.Reference(root)
		if err == nil {
			err = os.MkdirAll(out, 0755)
		}
		for i, b := range parts {
			if err != nil {
				break
			}
			err = os.WriteFile(filepath.Join(out, fmt.Sprintf("%d.jsonl", i)), b, 0644)
		}
	case "worker":
		if id == "" {
			return usageError("--id is required")
		}
		err = worker.Serve(root, id, addr)
	case "coordinator":
		wa, e := addresses(workers)
		if e != nil {
			return usageError(e.Error())
		}
		var ra []string
		if mode == "C" {
			ra, e = addresses(peers)
			if e != nil {
				return usageError(e.Error())
			}
		}
		if node < 0 || node > 2 || timeout < 10 || generation == 0 {
			return usageError("invalid replica, timeout, or generation")
		}
		if mode != "A" && mode != "B" && mode != "C" {
			return usageError("--mode must be A, B or C")
		}
		err = coordinator.Serve(coordinator.Config{Root: root, Addr: addr, Mode: mode, ID: node, Workers: wa, Peers: ra, Generation: generation, Timeout: time.Duration(timeout) * time.Millisecond, Events: events})
	case "submit", "result":
		client := http.Client{Timeout: 5 * time.Second}
		var resp *http.Response
		if cmd == "submit" {
			if request == "" || job == "" {
				return usageError("--request and --job are required")
			}
			b, _ := json.Marshal(map[string]string{"request": request, "job": job})
			resp, err = client.Post("http://"+addr+"/submit", "application/json", bytes.NewReader(b))
		} else {
			resp, err = client.Get("http://" + addr + "/result")
		}
		if err == nil {
			defer resp.Body.Close()
			if resp.StatusCode != 200 {
				b, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
				err = fmt.Errorf("%s: %s", resp.Status, strings.TrimSpace(string(b)))
			} else {
				_, err = io.Copy(stdout, resp.Body)
			}
		}
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}
func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

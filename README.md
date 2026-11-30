# Batch Coordinator Recovery

A GOMS learning project to compare coordinator recovery for a deterministic
batch job: an in-memory baseline, a single coordinator with a write-ahead log
and automatic restart, and three Raft replicas.

The CLI supports help and version. The first coordinator rule lives in
`internal/state`. For each job and final partition, it keeps the first selected
attempt in memory. Retrying returns the same winner, even if a different worker
offers its output. Callers can tell whether this command made a new selection.
Workers, output files, durable storage, and replicated decisions are future steps.

## Build and run the starter

Use Go 1.25 or newer. This starter was verified with Go 1.25.5 on macOS arm64.
It has no third-party dependencies and requires no Docker or external service.
From the repository root:

```sh
mkdir -p bin
go build -o bin/batchlab ./cmd/batchlab
./bin/batchlab help
./bin/batchlab version
```

An unsupported command, such as `./bin/batchlab submit`, prints an error and
exits with status 2. Passing no arguments prints help. You can also run
`go run ./cmd/batchlab help` without building an explicit binary.

Development checks:

```sh
gofmt -l cmd internal
go vet ./...
go test ./...
```

To exercise the selection rule directly, run
`go test -v ./internal/state -run TestSelectKeepsFirstWinner`.
The test offers A and then B for the same partition. Both calls return A,
and only the first reports a new selection. Other jobs and partitions choose
their own winners.

## Intended experiment

The planned workload uses three worker processes to parse generated access
logs, count records by endpoint, and group endpoints by error-rate bucket.
The same workload, workers, storage assumptions, and fault injector will be
used with each coordinator design. All processes run on one host.

The central distinction is between repeated execution and accepted results.
Tasks may execute more than once. Immutable attempt outputs and a committed
manifest are intended to select one accepted attempt per final partition.
The project will measure process-level resilience; host failure, disk loss,
Byzantine behavior, and arbitrary network partitions are outside its core scope.

## Recommended implementation direction

Use Go with HTTP/JSON RPC from the standard library, local worker directories,
a shared input/output directory, and a shared deterministic application state
machine behind the three coordinator backends. Use an existing Raft library
rather than implement consensus. The recommended libraries for the first
integration spike are [HashiCorp Raft](https://pkg.go.dev/github.com/hashicorp/raft)
and its [BoltDB v2 store](https://pkg.go.dev/github.com/hashicorp/raft-boltdb/v2).
They are recommendations and are not installed or validated in this starter.
Select compatible tagged versions, verify the required Go version, and retain
`go.mod` and `go.sum` when the spike is implemented.

Raft's commit/apply and leader-read contracts must be checked in that spike
before relying on them. A library state flag alone is insufficient evidence
that a paused former leader can safely serve final results.

`cmd/batchlab` contains the CLI and `internal/state` contains the selection rule. Put generated inputs, state, outputs, and experiment evidence
under ignored `var/`. Future tracked reports should contain reviewed summaries
and reproducible commands, rather than every generated run directory.

## Delivery status

The intended deliverables are runnable source, automated experiments, a short
report, and recorded demonstrations with timelines derived from real events.
No recovery results or performance conclusions exist yet. Repository publication,
release tags, report submission, and recording uploads are separate delivery
actions to perform when requested.

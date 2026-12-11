# Batch coordinator recovery

A Go batch-processing system that compares three ways to recover after a coordinator crashes. Python runs experiments, injects failures and checks results. Method D uses previous measurements to choose a recovery method before a job starts.

Three workers process generated access logs through nine tasks. Three parse tasks read input shards, three count tasks calculate requests and errors per endpoint, and three group tasks produce error-rate summaries.

| Method | Recovery behavior |
|---|---|
| A · Memory | Restart the coordinator and rerun the job in a fresh generation. |
| B · Disk log | Restart, replay saved decisions and recover work from surviving workers. |
| C · Raft | Elect a leader from three replicas and continue using committed decisions. |
| D · Adaptive selection | Estimate A/B/C job times and launch the method with the lowest score. |

## Start here

| What to review | Where to look |
|---|---|
| Main findings, D's formula and the 180-run study | [Adaptive study](docs/adaptive-study.md) |
| Original 251-run A/B/C evaluation | [Recovery report](docs/report.md) |
| Architecture and correctness guarantees | [Design decisions](docs/design.md) |
| Failure scenarios, metrics and reproduction | [Experiment guide](experiments/README.md) |
| Recorded demonstrations | [A/B/C comparison](docs/compare.html) and [Raft election with logs](docs/paused-leader-demo.html) |
| Results, recordings and audit archives | [Evidence](docs/evidence) |

Download or clone the repository to open HTML demonstrations locally.

Across 16 equally weighted scenarios, D reduced mean job time by 18.3% compared with always using B. These measurements use one host, surviving disks, three workers and serial task dispatch. Crash probabilities are supplied assumptions. The adaptive study explains the scenario mix and limitations.

## Quick start

Use macOS or Linux, Go 1.25 or later, and Python 3.10 or later. Python uses its standard library. The first Go build downloads dependencies. Run these commands from the repository root.

```sh
mkdir -p bin
go build -trimpath -buildvcs=false -o bin/batchlab ./cmd/batchlab
python3 experiments/run.py one --binary bin/batchlab \
  --mode B --fault lost-ack --out var/wal-demo
python3 experiments/run.py check --out var/wal-demo
```

This generates input, starts the coordinator and three workers, crashes the coordinator after a saved decision, restarts it and retries the interrupted request. The runner checks final file contents and accepted-result history, then stops its child processes. A passing run exits with status zero.

Use a fresh output directory for every trial. Each run contains `events.jsonl` for the timeline, `processes.log` for process logs, `result.json` for selected output files and `observation.json` for checks and measurements.

Add `--visual` to open a diagram alongside the event log. After the run, open `visual.html` in its output directory to replay it. Playback slows events for readability. The [experiment guide](experiments/README.md#visual-replay) explains playback, election tracing and manual setup.

## Try Method D

After building the binary, run a job with a 50% forecast crash risk and a 1.5-second restart estimate.

```sh
python3 experiments/run.py one --binary bin/batchlab \
  --mode D --rows 600 --risk 0.5 --restart-estimate 1.5 \
  --fault coord --after-tasks 4 --delay 1.5 --visual --out var/adaptive-demo
```

D chooses from A, B and C before launch and prints its scores. The supplied calibration supports 600 or 60,000 records and a 200 ms Raft timeout setting. At 600 records, changing only `--risk` to `0.1` changes this choice from C to B. Use a new output directory for that run.

`--restart-estimate` is the forecast supplied to D. `--delay` is the actual injected restart wait for A/B. The selected mode and scores are recorded in `config.json`. See the [adaptive study](docs/adaptive-study.md) for calibration, held-out evaluation and reproduction.

## Code map

| Component | Responsibility |
|---|---|
| [cmd/batchlab/main.go](cmd/batchlab/main.go) | Command-line entry point. |
| [internal/coordinator](internal/coordinator) | Scheduling, dependency recovery and worker reconciliation. |
| [internal/decision](internal/decision) | Job state, conditional output selection, disk log and Raft integration. |
| [internal/worker](internal/worker) | Workload, HTTP exchange and immutable file storage. |
| [experiments/run.py](experiments/run.py) | Run trials and experiment schedules. |
| [experiments/supervisor.py](experiments/supervisor.py) | Start processes, inject faults and record events. |
| [experiments/audit.py](experiments/audit.py) | Verify output bytes, accepted history and failure behavior. |
| [experiments/adaptive.py](experiments/adaptive.py) | Calculate D's scores and choose a backend. |

## Verify the recorded results

These commands audit the shipped archives without launching coordinator or worker processes.

```sh
python3 tools/evidence.py verify docs/evidence/comparison.tar.gz
python3 tools/evidence.py verify docs/evidence/adaptive.tar.gz
```

The original campaign has 251 passing observations. The adaptive study has 180 passing observations. Each archive contains the recorded configurations, events, reference output and selected files needed to rerun its audit.

## Development checks

```sh
gofmt -l cmd internal
go vet ./...
go test -race ./...
python3 -m unittest discover -s experiments -v
BATCHLAB_BIN="$PWD/bin/batchlab" python3 -m unittest discover -s experiments -v
```

The final command also starts real processes and exercises failure windows. Run the build from Quick start first. Detailed schedules and the deliberately broken duplicate-acceptance check are in the [experiment guide](experiments/README.md).

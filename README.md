# Batch coordinator recovery

Run a deterministic batch job on three workers, interrupt a process, and inspect which work the coordinator recovers. One Go executable supports three experiments:

| Mode | On coordinator failure |
|---|---|
| A · Memory | The supervisor restarts the coordinator, resubmits the input into a fresh job generation, and reruns the pipeline. |
| B · Write-ahead log | The restarted coordinator replays synced decisions, advances the worker epoch, and reconciles its job with surviving worker inventories. |
| C · Raft | Two surviving replicas elect a leader. It commits a higher epoch, reconciles workers, and serves results through a leadership check and an applied-state barrier. |

## Start here

This project compares recovery from coordinator process failure in a batch job. Go runs the workers and coordinator. Python starts experiments, injects failures, verifies results and chooses a recovery method before a job starts.

| What to find | Where to look |
|---|---|
| Main findings, Method D's formula and limitations | [Adaptive study](docs/adaptive-study.md) |
| Original A/B/C recovery measurements | [Recovery report](docs/report.md) |
| Architecture, failure handling and assumptions | [Design](docs/design.md) |
| Build and run a complete job with an injected failure | [Run a failure experiment](#run-a-failure-experiment) |
| Command-line entry point | [cmd/batchlab/main.go](cmd/batchlab/main.go) |
| Scheduling and recovery | [internal/coordinator](internal/coordinator) |
| Saved choices, disk log and Raft replication | [internal/decision](internal/decision) |
| Parse, count, group and worker file storage | [internal/worker](internal/worker) |
| Method D selection code | [experiments/adaptive.py](experiments/adaptive.py) |
| Experiment schedules, metrics and reproduction | [Experiment guide](experiments/README.md) |
| Auditable raw results | [Evidence files](docs/evidence) |
| Presentation | [PDF](docs/adaptive-recovery-20min.pdf) and [PowerPoint with notes](docs/adaptive-recovery-20min.pptx) |
| Recorded browser demonstrations | [A/B/C comparison](docs/compare.html) and [Raft election with logs](docs/paused-leader-demo.html) |
| Tests and verification commands | [Development checks](#development-checks) |

Download or clone the repository to open the HTML demonstrations locally. From the repository root on macOS, run `python3 experiments/closing_demo.py` for the guided closing demo. It opens recorded demonstrations and calculates D's choices from the saved calibration profile. Use `--rehearse` to print its speaking cues.

The adaptive study contains 180 passing process runs and evaluates 16 weighted scenarios. D reduced mean job time by 18.3% compared with always using B for that scenario mix. The tests use one host, surviving disks, three workers and serial task dispatch. Crash probabilities are supplied assumptions.

## Method D · Adaptive selection

Python chooses A, B or C before starting a job. The [adaptive study](docs/adaptive-study.md) compares the choices across two workload sizes and three coordinator crash points. [PowerPoint with notes](docs/adaptive-recovery-20min.pptx) · [PDF slides](docs/adaptive-recovery-20min.pdf) · [Slide 8 replay](docs/paused-leader-demo.html)

```sh
go build -trimpath -buildvcs=false -o bin/batchlab ./cmd/batchlab
python3 experiments/run.py one --binary bin/batchlab --mode D --rows 600 \
  --risk 0.5 --restart-estimate 1.5 --fault coord --after-tasks 4 \
  --delay 1.5 --visual --out var/adaptive-demo
```

Use a fresh output directory for each run. The supplied profile supports 600 or 60,000 records and a 200 ms timeout. D accepts `--fault none` or `--fault coord`. The risk is a per-job probability from zero to one. The restart forecast and actual injected wait are in seconds. At 600 rows, changing only `--risk` from 0.5 to 0.1 switches this forecast from C to B. The chosen mode and scores appear in `config.json` and the terminal result. Add `--recovery-target 1` to penalize recovery beyond one second. A coordinator crash can target any completed task count from 1 through 8 via `--after-tasks`. Omitting it retains the original selection failpoint.

## Results and demonstrations

Open the [three-way recovery replay](docs/compare.html) locally in a browser. It starts one second after the crash. Change the A/B restart delay from 2 s to 0.5 s to see which clients have a result by then. Reset and press Play to follow the recovery from the crash. Each bar shows one recorded trial, and each dot represents a trial that met the selected time limit when filled. The comparison uses 110 archived coordinator-crash trials. Rebuild the embedded measurements with `python3 tools/compare.py` after verifying the archive.

Read the [short report](docs/report.md) for the measured WAL-versus-Raft comparison. Open the [presentation](docs/presentation.html) in a browser for the six-slide walkthrough.

| Recorded demonstration | Evidence |
|---|---|
| A WAL coordinator dies after selecting an output and before its HTTP reply reaches the client. | [Captioned recording](docs/evidence/wal-lost-reply.mp4) · [Actual event timeline](docs/evidence/wal-lost-reply.events.jsonl) · [Live terminal capture](docs/evidence/wal-lost-reply.cast) |
| A Raft leader pauses, a replacement raises the epoch, and the former leader resumes. | [Captioned recording](docs/evidence/raft-paused-leader.mp4) · [Actual event timeline](docs/evidence/raft-paused-leader.events.jsonl) · [Live terminal capture](docs/evidence/raft-paused-leader.cast) |

The captions are paced for reading. The timestamps come from the run supervisor. The terminal captures recorded each trial as it happened. Play them locally with `asciinema play`. To audit the saved campaign without starting any services:

```sh
python3 tools/evidence.py verify docs/evidence/comparison.tar.gz
```

Every trial has a saved schedule, event stream, selected output, sequential reference and acceptance history. The archive includes the worker execution records used to count repeat work. [Summary CSV](docs/evidence/summary.csv) · [Downloadable audit evidence](docs/evidence/comparison.tar.gz)

## Run a failure experiment

Use macOS or Linux, Go 1.25 or later, and Python 3.10 or later. The runner uses Unix process signals and loopback TCP ports. Initial dependency download requires network access. Run these commands from the repository root:

```sh
mkdir -p bin
go build -trimpath -buildvcs=false -o bin/batchlab ./cmd/batchlab
python3 experiments/run.py one --binary bin/batchlab --out var/wal-demo --mode B --fault lost-ack
python3 experiments/run.py check --out var/wal-demo
```

To watch an animated, step-by-step diagram while the script runs, add `--visual`:

```sh
python3 experiments/run.py one --binary bin/batchlab --mode B --fault lost-ack --out var/visual-wal --visual
python3 experiments/run.py one --binary bin/batchlab --mode C --fault pause --out var/visual-raft --visual
```

The script opens a local browser page. The event log highlights the entry matching the diagram. Select a row to pause at that event, then expand **Raw event** to inspect its original fields from `events.jsonl`. Guided playback starts at the first event so a subsecond crash is readable. **Follow live** jumps to the newest observed event during a run. **Pause**, **Next**, **Back**, or the slider let you inspect the same trace afterward. Blue packets illustrate task dispatch and green packets show results returning. Select **Jump to fault** to pause at the confirmed failure. The diagram and log advance together. Playback gives leadership changes extra time and respects the browser’s reduced-motion setting. Raft leadership changes are observed at the coordinator; individual votes are not traced. Task squares count distinct completed tasks for the current job, even if a worker holding data later stops. The clock shows real event time at each step. Browser controls never pause the Go processes.

Method D opens with predicted scores for A, B and C. A and B show the supervisor restart delay. For Raft, open the [recorded election](docs/paused-leader-demo.html) and press **Watch election** for the heartbeat and voting sequence, or **Jump to fault** then **Play** for the two follower clocks.

### Record a Raft election

Run these commands from the project root with a fresh output directory.

```sh
python3 experiments/trace_raft.py
python3 experiments/run.py one --binary bin/batchlab-traced --mode C --fault pause --visual --out var/raft-election
```

The teaching build adds probes to a temporary copy of HashiCorp Raft v1.7.3. It leaves the module cache, normal executable and benchmark code paths unchanged. Use the normal binary for measurements. Probes add overhead. The saved replay merges selected lines from `processes.log` with the original numbered events after the run, aligning local wall-clock readings to the runner’s monotonic start. The diagram slows down messages for readability. Their flight times are illustrative. Older traces without probes omit the rings.

Each ring counts down to a follower’s next randomized heartbeat check. A heartbeat updates the time of last contact. A check can fire while contact is still recent, so the follower waits again. When silence lasts long enough the candidate seeks preliminary support, then needs two actual votes including its own. A request to a paused peer can go unanswered. The `raft_won`, `elected` and `ready` rows distinguish winning the vote, reporting leadership and becoming ready to coordinate work.

After the run, open `visual.html` in the output directory for a standalone replay. For headless use add `--no-open` alongside `--visual`. The page location prints on stderr and the usual JSON result stays on stdout. Use the standard runner without `--visual` for timing campaigns.

Choose a new output directory each time. The command generates input, computes the sequential reference, starts real worker and coordinator processes, and holds a selection response at a named failpoint. It kills the WAL coordinator, restarts it, retries and checks the committed history and output bytes. The runner stops its own children. Its exit status is zero when the checks pass.

Inspect `var/wal-demo/events.jsonl` for the observed sequence, `result.json` for the committed manifest and history, and `observation.json` for the measurements. The files named by the manifest are relative to the run directory. Each final partition can be compared to `reference/<part>.jsonl`.

Other reproducible examples:

```sh
python3 experiments/run.py one --binary bin/batchlab --out var/worker-demo --mode A --fault worker
python3 experiments/run.py one --binary bin/batchlab --out var/pause-demo --mode C --fault pause
python3 experiments/run.py one --binary bin/batchlab --out var/quorum-demo --mode C --fault quorum
```

## Run the processes yourself

First generate input and the independent expected output. Start each worker command in its own terminal and leave it running.

```sh
bin/batchlab generate --root var/manual --seed 17 --rows 600
bin/batchlab reference --root var/manual --out var/manual/reference
bin/batchlab worker --root var/manual --id w0 --addr 127.0.0.1:7100
bin/batchlab worker --root var/manual --id w1 --addr 127.0.0.1:7101
bin/batchlab worker --root var/manual --id w2 --addr 127.0.0.1:7102
```

In a fourth terminal start a single WAL coordinator. Then submit and inspect the job from a fifth terminal:

```sh
bin/batchlab coordinator --root var/manual --mode B --addr 127.0.0.1:7200 --workers 127.0.0.1:7100,127.0.0.1:7101,127.0.0.1:7102
```

```sh
bin/batchlab submit --addr 127.0.0.1:7200 --request example-1 --job access-logs
bin/batchlab result --addr 127.0.0.1:7200
```

Repeat the result command until `complete` is true. Admission can briefly return unavailable while an epoch is being established. Use the same request ID when retrying. Restarting B on the same directory retains the job. The experiment runner automates that restart in the controlled crash scenarios. Stop manual processes with Ctrl-C.

For manual C, choose a fresh root and start its workers. Launch three coordinator processes with distinct HTTP addresses and `--id 0`, `--id 1`, `--id 2`. Each uses `--mode C`, the same three worker addresses and the same ordered `--raft-peers 127.0.0.1:7300,127.0.0.1:7301,127.0.0.1:7302`. The ID selects the process's Raft address. Submit and read through the elected coordinator. The runner automates address allocation and leader discovery.

## Workload and decisions

Map tasks parse JSONL access-log shards. Reduce tasks fetch those map partitions from workers over HTTP and calculate request and error counts per endpoint. HTTP statuses 500–599 are errors. A fixed FNV-1a hash routes each endpoint to one reducer. Final tasks group endpoints by exact integer error-rate comparisons and sort endpoint names within each bucket. The bucket boundaries are 0%, (0%, 1%), [1%, 5%), and [5%, 100%]. Each run writes three canonical output partitions, including zero-byte empty partitions.

A worker stores intermediates in its local directory. A crashed worker's RPC endpoint becomes unavailable. The coordinator walks the job graph backward from each missing final partition until it finds surviving data or a shared input shard. Multiple attempts can compute one partition. Each publishes its own immutable object. A conditional decision records the first winner, and completion commits the manifest. Unselected complete objects may remain in the run directory.

The historical first-winner exercise is under `internal/state`. The running application uses the full state machine in `internal/decision`, including admission, epoch, object reference, acceptance history and manifest. Read the [design decisions](docs/design.md) for the crash sequence and assumptions.

## Reproduce the comparison

```sh
python3 experiments/run.py matrix --binary bin/batchlab --out var/comparison-new --profile full --suite main
python3 experiments/run.py matrix --binary bin/batchlab --out var/comparison-new --profile full --suite sensitivity
python3 experiments/fault_sweep.py --binary bin/batchlab --out var/comparison-new --profile full
python3 experiments/run.py summary --out var/comparison-new
```

The full campaign runs serially. Its 170 main trials include actual 0.5, 2, 5, 15 and 30 second restart waits. The configured main waits alone total 17 minutes 30 seconds. Twenty sensitivity trials and 50 separate injected-fault correctness schedules follow, alongside additional failure-free controls. The runner records the binary and script digests, machine, Python version, planned fault, seed, actual event order, and results. Its summary reports medians, ranges and denominators. Interrupting a trial can leave an incomplete run directory. Use a new directory for a fresh campaign.

The [experiment guide](experiments/README.md) defines each phase, the failpoints and the audit checks.

## Development checks

```sh
gofmt -l cmd internal
go vet ./...
go test -race ./...
python3 -m unittest discover -s experiments -v
BATCHLAB_BIN="$PWD/bin/batchlab" python3 -m unittest discover -s experiments -v
```

The opt-in Python tests start child processes and inject real faults. Use an available loopback interface. The baseline and WAL modes share worker storage assumptions with Raft. All processes live on one host. The findings describe process failure with surviving disks and shared final output storage.

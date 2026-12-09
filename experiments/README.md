# Reproducing the experiments

From the repository root, build the candidate and choose a fresh directory for each single trial. Python uses only its standard library. The supervisor needs permission to bind loopback sockets, launch processes, and send POSIX signals to its own children.

```sh
mkdir -p bin var
go build -trimpath -buildvcs=false -o bin/batchlab ./cmd/batchlab
python3 experiments/run.py one --binary bin/batchlab --out var/first-retry --mode B --fault lost-ack --delay 0.5
python3 experiments/run.py check --out var/first-retry
```

For Method D, see the [adaptive study](../docs/adaptive-study.md) and [runner example](../README.md). For coordinator crashes, --after-tasks accepts a completed task count from 1 through 8.

The fixed modes are A (memory), B (write-ahead log), and C (three Raft replicas). All three fixed modes support `none`, `worker`, and `coord`. B and C add `lost-ack`. Only C supports `pause` and `quorum`. The input defaults to 600 records generated with seed 17. Use `--rows` and `--input-seed` to change these. A separate schedule seed `--seed` controls choices such as the worker targeted by a stale request. For a single trial, choose `--ordinal 1` or `2` for the first or second matching failpoint. Worker failures can also target the third completed map.

## Timing and correctness runs

```sh
python3 experiments/run.py matrix --binary bin/batchlab --out var/campaign --profile full --suite main
python3 experiments/run.py matrix --binary bin/batchlab --out var/campaign --profile full --suite sensitivity
python3 experiments/fault_sweep.py --binary bin/batchlab --out var/campaign --profile full
python3 experiments/run.py summary --out var/campaign
```

The main schedule interleaves conditions in seeded blocks with ten repetitions each. It covers failure-free and worker-crash cases for each mode, A/B coordinator crashes at 0.5, 2, 5, 15 and 30 seconds, and one C leader-failover comparator. Sensitivity uses 400 ms instead of the main Raft timeout setting of 200 ms and compares a five-second B restart with C failover. Timeout control affects Raft in C. A/B retain their configured restart delays. The separate correctness sweep retains failure-free controls and schedules 50 distinct injected faults. It logs schedule and input seeds, alternates fault types and modes, varies failpoint ordinals, and selects brief A/B restart delays. A seed records intended choices. Actual RPC ordering and leader identity are available in the trace.

Use `--profile ab` for the 140+20+50 fallback. Use `--dry-run` to print a schedule, or `--suite smoke` for one instance per applicable fault and mode. To collect only part of the main schedule, add `--only-modes A,B`, then collect C separately. When the candidate and settings match, `--resume` reuses existing observations, including failures. A run directory without a finished observation requires inspection. Keep partial evidence under its original identity if making a separately identified rerun. Run timing trials serially on the same idle host.

## Raw evidence

Each run retains its intended configuration, process addresses and logs, generated input specification, sequential reference bytes, worker execution logs, durable state, final output objects, authoritative result snapshot, supervisor event stream, and checked observation. A trace event's sequence number and milliseconds use one surviving supervisor clock. Coordinator timestamps in this stream mark receipt of a synchronous event request. A gate entry identifies its triggering sequence number. The supervisor releases a blocked gate after confirming the intended action. The original lost-ack request returns a transport failure after the coordinator dies while its acknowledgement is held.

The checker validates all three manifest entries, their matching unique transitions in the authoritative history, immutable file paths, completion descriptors, digests, and byte equality against the sequential reference. B/C retries propose a different candidate job for the original request ID and specification. The response must retain the initial identity. During quorum loss, the supervisor records the surviving replica's local winners and history before and after attempting a fresh valid output selection, while both followers are confirmed dead. Only a quorum-checked result after restoration can establish completion.

### Interpreting the columns

| Measure | Endpoints or definition |
| --- | --- |
| Total | First client submission starts to first supervisor observation of a completed authoritative manifest. The offline checker subsequently validates that manifest. |
| Fault to progress | Signal sent to first later task completion, selection or job completion observed. Other worker tasks can advance before the coordinator detects lost data. |
| Fault to result | Signal sent to completed authoritative manifest observed. |
| Detection | For a killed worker, signal sent to the coordinator's inventory/RPC failure report for that worker. For a coordinator signal, time until the supervisor confirms termination or stop. |
| Restart or election | Confirmed coordinator fault to successor's committed epoch. Includes configured A/B delay or Raft failure detection and election. |
| Actual restart wait | Supervisor's termination confirmation to restart launch for A/B. |
| Reconciliation | Committed successor epoch to inventory completion, or worker loss detection to next inventory completion. |
| Post-reconciliation to result | Inventory completion to completed manifest observed. Includes scheduling, publication and client observation. |
| Recomputed service | Sum of supervisor dispatch-to-successful-return intervals for repeated post-fault tasks with matching actual worker starts. A failed or interrupted repeat does not contribute a completed service interval. |
| Repeated executions | Worker-recorded starts beyond one per logical stage and partition across generations. Repeated dispatches are separately counted from coordinator events. |

A missing phase is stored as JSON null and contributes no sample to that phase's median or range. The summary reports planned, observed, completed, passing, violation and inconclusive counts. Each metric has its own sample count. Successful timing samples require a passing audit. Some intervals overlap, and the measures should be read independently.

## Checker tests

```sh
python3 -m unittest discover -s experiments -v
BATCHLAB_BIN="$PWD/bin/batchlab" python3 -m unittest discover -s experiments -v
```

The second invocation also exercises seven real-process fault windows. Use a separate time slot for it when collecting serial timings.

## Validate the checker and share the evidence

The full correctness driver includes 50 distinct injected-fault schedules and retains all generated failure-free controls. It records the supplemental schedule and driver digest before executing additional conditions. Use `--resume` to pick up newly scheduled trials when the original mixed control/fault matrix is already complete.

Run the deliberate guard-disabled negative control separately. It builds a temporary copy, removes the conditional selection guard there, then runs a real WAL lost-reply trial. The outer command succeeds when the checker rejects duplicate acceptance with identical final bytes.

```sh
python3 experiments/negative_control.py --out var/negative-example
python3 tools/evidence.py bundle var/campaign var/campaign.tar.gz
python3 tools/evidence.py verify var/campaign.tar.gz
```

The archive contains planned schedules, environment digests, per-run configurations, result snapshots, selected object bytes and completion descriptors, sequential output, worker starts, event logs and observations. Full worker directories and unselected attempts remain in the original run roots. Verification extracts into a temporary directory, repeats each audit, and compares the regenerated summaries byte for byte.

The recorded campaign used the binary and supervisor source available at revision `4f7a7b4`. A later runner cleanup explicitly closes HTTP error responses after reading them. The published archive preserves the original fingerprints. To repeat with exactly the measured sources, export that revision and use its README commands. Use a fresh campaign directory for data from another revision.

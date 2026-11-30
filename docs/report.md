# When does a replicated batch coordinator recover faster?

With a 0.5 s restart delay, WAL recovered in 0.661 s and Raft in 0.706 s by median. The first tested restart delay at which Raft had the lower median was 2 s. At a 2 s restart delay, WAL took 2.161 s. The observed WAL and Raft ranges overlap at 0.5 s. The experiment locates the change between tested settings on this host. It does not estimate an exact crossover point. [Grouped measurements](evidence/summary.csv)

## Experiment

Three worker processes parse 600 generated access records, count requests and errors per endpoint, and group endpoints into error-rate buckets. A sequential implementation computes the expected bytes. Every mode runs the same deterministic nine logical tasks, transfers intermediate partitions over loopback HTTP and publishes final objects to the same kind of shared storage. Only the coordinator recovery policy changes. A starts a fresh job, B replays its synced write-ahead log, and C elects a new leader among three persistent Raft replicas.

The supervisor kills the active coordinator after its first final selection. B waits the assigned interval before restarting. C can elect immediately after failure detection. The comparison uses ten interleaved repetitions per timing condition, input seed 17 and one frozen Go executable. Git revision `4f7a7b4` reproduces the measured runtime. The measured runner is also available in that revision. The final runner explicitly closes HTTP error responses after reading them. The fault-sweep driver extends the schedule with distinct fault seeds. The binary SHA-256 is `b4ce2b67b65471cd2aa2063a160760805d25cdd93c257361b92cdef204169797`. Reported times come from the supervisor's monotonic clock. Total job time starts at client submission with the cluster already ready. Recovery time starts at the fault signal and ends at the first observed completed authoritative result that passes the offline audit. Startup and initial leader election precede the total-job clock. [Method and field definitions](../experiments/README.md)

## Coordinator crash

Each entry is a median followed by the observed minimum and maximum. All five rows use the same ten C failovers. Counting those reused values as separate trials would inflate the sample.

| A/B restart delay (s) | A fresh rerun (s) | B WAL replay (s) | C Raft (s) |
|---|---|---|---|
| 0.5 | 0.876 (0.805–0.938) | 0.661 (0.650–0.695) | 0.706 (0.592–0.864) |
| 2 | 2.386 (2.338–2.438) | 2.161 (2.115–2.182) | 0.706 (0.592–0.864) |
| 5 | 5.373 (5.344–5.430) | 5.160 (5.145–5.182) | 0.706 (0.592–0.864) |
| 15 | 15.404 (15.340–15.463) | 15.174 (15.123–15.384) | 0.706 (0.592–0.864) |
| 30 | 30.397 (30.361–31.056) | 30.170 (30.147–30.214) | 0.706 (0.592–0.864) |

![Measured recovery time by restart delay. The table above provides the values.](evidence/recovery.png)

At the five-second setting A repeated 7 (7–7) logical task executions across its two jobs. B repeated 0 (0–0) and C repeated 0 (0–0). The first bucket already depends on all three maps and all three reducers. A therefore discards seven completed tasks at this fault window. B and C recover the committed bucket selection and find the surviving partitions through worker inventory.

## Failure-free work and worker loss

| Mode | Failure-free job (ms) | Worker-crash job (ms) | Fault to result (ms) | Repeated worker starts |
|---|---|---|---|---|
| A | 351 (323–388) | 385 (308–434) | 325 (259–373) | 2 (2–2) |
| B | 357 (307–389) | 389 (349–414) | 330 (285–352) | 2 (2–2) |
| C | 587 (491–628) | 617 (549–704) | 555 (490–623) | 2 (2–2) |

C's failure-free run includes replicated decisions and checked result reads. A worker crash removes its intermediate data from the scheduler's reach in every mode. The surviving workers reconstruct missing dependencies and finish the same job. Repeats count actual worker starts beyond the first for a logical stage and partition. An RPC sent to a dead worker is tracked separately as a dispatch.

## Where recovery time goes

| Phase, milliseconds | A · 5 s restart | B · 5 s restart | C · failover |
|---|---|---|---|
| Signal to confirmed process death | 1.4 (1.1–3.8) | 1.4 (1.2–6.6) | 3.8 (1.2–4.8) |
| Actual wait until restart launch | 5005.1 (5000.5–5010.1) | 5005.1 (5001.5–5008.2) | n/a |
| Confirmed death to active successor epoch | 5032.4 (5022.4–5046.0) | 5044.2 (5036.5–5050.5) | 477.7 (327.8–629.5) |
| Active epoch to inventory completion | 29.1 (21.7–43.9) | 25.1 (22.2–29.4) | 42.6 (30.5–55.5) |
| Inventory completion to valid result | 319.4 (294.8–344.3) | 88.8 (80.6–102.8) | 203.2 (163.5–223.1) |
| Service time of completed repeated tasks | 227.8 (195.8–244.6) | 0.0 (0.0–0.0) | 0.0 (0.0–0.0) |

The restart/election interval already includes the A/B wait or Raft's internal failure detection, election and epoch commitment. Recomputed service is measured within post-fault processing and can overlap another interval. Adding these rows or their medians would double-count time. The summary CSV also gives each phase's sample count, first progress, total job time, attempted dispatches and repeated executions for every condition.

| Heartbeat / election setting | WAL with 5 s restart (s) | Raft failover (s) |
|---|---|---|
| 200 ms | 5.160 (5.145–5.182) | 0.706 (0.592–0.864) |
| 400 ms | 5.161 (5.124–5.177) | 1.094 (0.813–1.407) |

The second setting increases C's heartbeat and election timeouts from 200 to 400 ms and its leader lease from 100 to 200 ms. The commit timer stays at 10 ms. B has no election timer and keeps its five-second restart as a matched control. This measures the combined timeout configuration.

## Correctness under targeted failures

| Campaign | Scheduled / executed | Completed | Passed audit | Runs with violations | Inconclusive |
|---|---|---|---|---|---|
| Main timing | 170 | 170 | 170 | 0 | 0 |
| Timeout sensitivity | 20 | 20 | 20 | 0 | 0 |
| Sweep with an injected fault | 50 | 50 | 50 | 0 | 0 |
| Sweep controls | 11 | 11 | 11 | 0 | 0 |

The 50 distinct seeded fault schedules comprised 15 worker crashes, 15 coordinator crashes, 10 lost replies, 5 paused leaders, 5 majority losses. Eleven additional controls used the same varying-input sweep. Every schedule records intended choices and the actual ordered events. The audit compares selected bytes with the sequential reference, verifies object completion and digest, and counts accepted transitions against the manifest. B/C request retries must return the original job. A minority replica must reject an authoritative read and a fresh selection, with its applied history unchanged during the observed outage. [Portable audit evidence](evidence/comparison.tar.gz)

In a separate negative control, removing only the first-winner guard in a temporary build produced accepted partitions `[0, 0, 1, 2]`. All three selected outputs still matched the reference. The checker rejected the duplicate transition. This intentional failure is excluded from the campaign totals. [Negative control](evidence/negative-control.json)

## A committed selection whose reply was lost

Run `correctness-B-lost-ack-0.05-r01-s827301042` selected partition 1 with attempt `d9d0fc3e8788da8a5c252f92079596d1`. The traces below preserve the supervisor's observed order, including responses that took place during reconciliation.

| Elapsed from run start | Trace event | What happened |
|---|---|---|
| 0.360 s | 33 | Partition 1 has a synced winner. The HTTP reply is held. |
| 0.361 s | 36 | The supervisor confirms the coordinator process has died. |
| 0.361 s | 37 | The waiting client observes a closed connection. |
| 0.415 s | 38 | The supervisor launches B on the same WAL. |
| 0.442 s | 41 | The restarted coordinator has applied its higher epoch. |
| 0.447 s | 45 | Retrying the selection returns the original attempt. |
| 0.514 s | 52 | The client reads a completed manifest. The checker verifies its history and bytes. |

A second demonstration pauses a Raft leader, observes the replacement's epoch on one worker, resumes the old process, and tests an old dispatch on that same worker. The former leader refuses an authoritative result. A worker that has yet to see the higher epoch can still do redundant work. The conditional selection and committed manifest prevent a late result from replacing a winner. The MP4s replay recorded events at reading speed. The terminal captures retain live observation timing and can be played locally with asciinema. [WAL recording](evidence/wal-lost-reply.mp4) · [WAL timeline](evidence/wal-lost-reply.events.jsonl) · [Raft recording](evidence/raft-paused-leader.mp4) · [Raft timeline](evidence/raft-paused-leader.events.jsonl) · [Live WAL capture](evidence/wal-lost-reply.cast) · [Live Raft capture](evidence/raft-paused-leader.cast)

## Scope

One Apple arm64 host ran macOS 26.3 with Go 1.25.5 and Python 3.14.7. All process faults left shared input, published objects and local disks intact. The job is small, the scheduler dispatches one task at a time, and instrumentation, polling and filesystem latency contribute to the measurements. A real watchdog might detect process death differently. Elections, OS scheduling and RPC timing vary even with a fixed input and fault seed. These runs do not establish behavior under machine or disk loss, Byzantine faults or arbitrary network partitions. The measured violation counts apply to the recorded schedules.

To repeat the checks offline, run `python3 tools/evidence.py verify docs/evidence/comparison.tar.gz` from the project root. It recomputes per-run audits and metrics and regenerates both grouped summaries. [Design decisions](design.md) · [Run instructions](../README.md) · [Presentation](presentation.html)

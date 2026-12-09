# Choosing a recovery strategy before a job starts

Across 16 equally weighted scenarios, the adaptive policy averaged **668 ms** from submission to a valid result. The best fixed policy, B, averaged **818 ms**. The reduction was **18.3%** for this mix. The calculation uses the recorded outcome of each selected strategy on held-out inputs. The assumed crash frequencies and restart delays define the mix.

[Presentation](adaptive-recovery-20min.pptx) · [PDF](adaptive-recovery-20min.pdf) · [Offline demo for slide 8](paused-leader-demo.html) · [Original experiment](report.md)

## Decision rule

Method D runs in Python before the first Go process starts. Given a job size, a forecast probability of one coordinator crash and an estimated restart delay, it estimates each mode's job time. The measured healthy and crashed times both cover submission through the client's first valid result. Initial cluster startup and the cost of running the selector fall outside this clock.

    expected = (1 − risk) × healthy mean + risk × crash mean

For A and B, calibration subtracts the configured 100 ms wait from each crashed sample. D adds the forecast delay back in. This assumes each extra millisecond of configured downtime adds one millisecond to job time. C retains measured election time. Three crash positions receive equal weight. D picks the lowest score, breaking exact ties in A, B, C order. Only the selected backend runs. Once work starts the choice is fixed. The profile stays frozen until another calibration.

An optional recovery target adds a cost of one millisecond per millisecond late, weighted by crash risk. This uses the positive excess of each predicted fault-to-result time over the target, averaged over crash samples. The results below use the default zero penalty.

## Design and evidence

A separate [archive](evidence/adaptive.tar.gz) contains 180 passing, real-process trials. Commit `36263d5` preserves the runner used for collection. All runs used the original Go executable and a 200 ms Raft timeout setting. The original [251-run campaign](report.md) remains a separate evaluation.

| Setting | Calibration | Held-out evaluation |
|---|---|---|
| Input sizes | 600 and 60,000 rows | 600 and 60,000 rows |
| Seeds | 100, 101, 102 | 200, 201, 202 |
| Conditions | Healthy or crash after task 1, 4 or 8 | Same boundaries |
| A/B restart delay | 100 ms | 100 ms and 1,500 ms |
| Process runs | 72 | 108 |

The supervisor blocks the chosen task completion event, kills the active coordinator, confirms its exit and lets the surviving system continue. The audit checks the event sequence, crash boundary, successor epoch, request identity, accepted output history and final bytes. Task counts measure work completed out of nine. The original campaign instead targeted the first final selection.

For each size and restart delay, the evaluation combines held-out healthy and crashed totals at assumed crash probabilities of 0%, 10%, 50% and 100%. The same healthy observations and C failovers serve both restart delays. The 16 scenarios reuse observations. They are weighted comparisons, with three independently seeded inputs per measured condition. The selector sees the forecast, never the injected event or its position. Direct launches separately verified all three choices.

| Rows | A/B wait | D at 0% | D at 10% | D at 50% | D at 100% |
|---:|---:|---|---|---|---|
| 600 | 0.1 s | B | B | B | B |
| 600 | 1.5 s | B | B | C | C |
| 60,000 | 0.1 s | A | B | B | B |
| 60,000 | 1.5 s | A | B | C | C |

| Policy or forecast | Weighted mean job time |
|---|---:|
| A, fresh job | 897 ms |
| B, write-ahead log | 818 ms |
| C, Raft | 888 ms |
| D, matched risk and wait | 668 ms |
| D, half the actual restart wait | 709 ms |
| D, twice the actual restart wait | 674 ms |
| D, half the assumed risk | 689 ms |

The cost of a bad forecast depends on whether it changes the choice. With 60,000 rows, 50% risk and a 1.5 s delay, a 0.75 s forecast switches D from C to B. The weighted mean rises from 1,052 ms to 1,358 ms.

## Workload size and crash timing

Mean healthy job times for A/B/C grew from 381/365/567 ms at 600 records to 556/568/807 ms at 60,000. Task count and worker count stayed fixed. With the larger input and 100 ms A/B wait, the measured means after a crash were as follows.

| Tasks already finished | A | B | C | Repeated executions A/B/C |
|---:|---:|---:|---:|---|
| 1 | 681 ms | 661 ms | 1,233 ms | 1 / 0 / 0 |
| 4 | 821 ms | 447 ms | 1,008 ms | 4 / 0 / 0 |
| 8 | 654 ms | 225 ms | 758 ms | 8 / 0 / 0 |

These timings apply to one machine with intact disks, three workers, serial dispatch and synthetic input. Failure rates are assumed. A permits a fresh job identity, so the comparison assumes a caller that can tolerate starting over. Applications requiring the original job identity should use B or C directly. The sample sizes and workload mix limit generalization.

## Reproduction

From the repository root, verify the recorded observations and regenerate the [calibration](evidence/adaptive-profile.json) and [per-scenario results](evidence/adaptive-results.json) in a separate directory.

```sh
python3 tools/evidence.py verify docs/evidence/adaptive.tar.gz
python3 experiments/adaptive_report.py docs/evidence/adaptive.tar.gz --out var/rescored
```

To collect a new campaign, use a fresh directory and archive name. The study launches 180 local jobs serially. Each configuration, trace and outcome lives in its own subdirectory.

```sh
go build -trimpath -buildvcs=false -o bin/batchlab ./cmd/batchlab
python3 experiments/adaptive_study.py --binary bin/batchlab --out var/new-study
python3 tools/evidence.py bundle var/new-study var/new-study.tar.gz
python3 tools/evidence.py verify var/new-study.tar.gz
python3 experiments/adaptive_report.py var/new-study.tar.gz --out var/new-scores
```

Use `--calibration var/new-scores/adaptive-profile.json` to run D with the newly measured profile. [Implementation](../experiments/adaptive.py) · [Trial schedule](../experiments/adaptive_study.py) · [Scoring](../experiments/adaptive_report.py)

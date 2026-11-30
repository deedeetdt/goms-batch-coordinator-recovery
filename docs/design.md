# Design decisions and failure model

The research question is when three coordinator replicas recover a deterministic batch job faster than restarting one coordinator from a write-ahead log (WAL). Every trial uses three worker processes on one host. All modes use the same worker protocol, input, dependency graph, immutable outputs, scheduler and fault runner.

| Decision | Why it matters | Observable check |
|---|---|---|
| Use Go and an existing Raft library | One executable serves the worker and coordinator roles. HashiCorp Raft owns replication and elections. The application owns job admission, output selection, leadership epochs and completion. | Run the same binary with three persistent coordinator identities in C. |
| Keep intermediates behind worker HTTP endpoints | A killed worker makes its intermediate files unavailable even though the experiment runs on one host. | Keep that process down and reconstruct its missing partition on a surviving worker. |
| Keep completed final objects in shared storage | A worker can die after publication. A committed reference must still resolve to the original bytes. | Compare every selected object with the sequential reference and check its digest. |
| Serialize first-winner decisions | A worker or client may retry after losing a response. A repeated task may create a second object, while the accepted transition history contains one winner per partition. | Drop the reply after selection, restart or elect, retry and inspect both manifest and history. |
| Reconstruct the work queue from inventory | Only job metadata and final selections require coordinator durability. Workers already know which intermediate partitions survived. | Inspect the inventory count and the sequence of map, reduce and bucket attempts after a fault. |
| Fence dispatch with a monotonic epoch | A worker persists the highest epoch it has observed. A delayed task from an old leader is then rejected. Before observation, redundant computation is possible. | Pause the old leader, install the new epoch at a worker, then deliver an old dispatch to that same worker. |
| Use a committed manifest as the reader contract | Directory listings include incomplete or unselected attempts. A reader needs a durable selection for all three partitions. | Read the manifest through the active coordinator and open its three selected objects. |

## Follow a decision across a crash

1. The worker writes a unique attempt object. Its identity includes the job, partition and attempt. The coordinator validates the published object before proposing its selection.
2. The coordinator applies a conditional decision. An empty partition gains a winner. A partition with an existing winner retains that reference and its original history entry.
3. B synchronizes the WAL before acknowledging. C waits for a replicated entry to commit and for the application state machine to apply it. The reply may still be lost.
4. A retry through the recovered coordinator returns the original winner. A completed job has a committed manifest containing all three winners. In C the result reader confirms leadership and waits for the applied-state barrier.

A loses its decisions on a coordinator crash. Its supervisor assigns a higher generation and resubmits into a fresh job namespace. B and C retain the original request and job. Repeated-execution measurements compare logical stage and partition across A's two generations. They count the extra work that full rerun requires.

## What the comparison covers

The shared input, final object directory and local disks survive process faults. Worker-local shuffle data is available only through its owning process. The experiments terminate, pause, resume or restart particular processes. Restoring a source from shared input models lineage recomputation, as discussed in the [RDD paper](https://www.usenix.org/system/files/conference/nsdi12/nsdi12-final138.pdf). The replicated coordinator uses the [Raft protocol](https://raft.github.io/raft.pdf). Workers' epoch check follows the principle of [fencing stale requests](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html).

A single-host timing measurement cannot establish resilience to machine loss, disk loss or arbitrary partitions. The report records the outcomes observed under its specified schedules. The correctness checker also examines acceptance history because two competing attempts may write identical bytes.

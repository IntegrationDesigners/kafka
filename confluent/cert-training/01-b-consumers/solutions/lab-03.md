# Solution: Lab 03 (`max.poll.interval.ms` and rebalance loops)

The finished tool is [`SlowConsumer.java`](./SlowConsumer.java). Results below are from a real run on the local cluster (kafka-clients 3.6.1, `session.timeout.ms=6000`, 1 partition). The sequence of events is stable; the exact times are not.

## Part A (`slow-a`: 10 records x 1.5 s, interval 10 s)
Observed:
```text
15:50:39.173 batch of 10 records from offset 0
15:50:54.183 COMMIT FAILED after 15011 ms: Offset commit cannot be completed since the consumer is not part of an active group...
15:50:54.184 LOST     [slow-demo-0]
15:50:54.203 ASSIGNED [slow-demo-0]
15:50:54.211 batch of 10 records from offset 0
... (the same every 15 s)
done: processed=70 distinct=10 commitFailures=7
```

1. After 10 s without a `poll()` the **heartbeat thread** (`kafka-coordinator-heartbeat-thread`) logs `consumer poll timeout has expired. This means the time between subsequent calls to poll() was longer than the configured max.poll.interval.ms...` and sends a leave-group request for the consumer. From that moment the consumer is no longer a member, so the group rebalances.
2. `CommitFailedException` ("not part of an active group for auto partition assignment; it is likely that the consumer was kicked out"). The consumer then calls `poll()` again, which rejoins the group; `LOST` means that the partition was taken away without the consumer having been able to commit or clean up. The next `poll()` re-reads from the **last committed offset** (0), so the same batch is read again.
3. 70 records processed, only 10 different ones: the consumer made **no progress at all**. Each round does 15 s of work and throws it away. The work is not "slow", it is lost, and the external service sees the same orders repeatedly. Lag stays the same.
4. No, one consumer is enough, because the broker only looks at how long each member takes between polls. A second consumer would make it worse: each eviction and each re-join forces a rebalance for the **whole group**, so healthy members stop (eager protocol) and re-read from their last commit too. This is the "rebalance storm".
5. Raise `max.poll.interval.ms` or lower `max.poll.records`. Lowering `max.poll.records` is the safer first step, since it bounds the time between polls without making a stuck consumer harder to detect. Raising the interval hides a hang for longer (see B3).

## Part B

| Run | Settings | Result |
|---|---|---|
| `slow-b` | 5 records, 10 s | each batch took 7.5 s, 4 batches, `processed=20 distinct=20 commitFailures=0` |
| `slow-c` | 10 records, 20 s | each batch took 15 s, 2 batches, 0 failures |
| `slow-d` | 10 records, 10 s, `offload` | each batch took 15 s (longer than the interval), 0 failures |
| `slow-e` | 1 record of 12 s, 10 s | `COMMIT FAILED` every time: the same record is re-read forever |

1. The first three. The rule: `max.poll.records x time per record < max.poll.interval.ms` (with margin) for inline processing. Offloading removes the time from the rule, since `poll()` is still called every 500 ms.
2. A **single** record already takes longer than the interval, so no batch size can satisfy the rule. Raise `max.poll.interval.ms` above the worst-case time for one record, or offload the work, or give the slow call a timeout so it cannot take 12 s.
3. A consumer that is really stuck (deadlock, endless retry) stays in the group for the whole interval, and its partitions get no consumer in the meantime. The default is 5 minutes. `session.timeout.ms` does not help here: the heartbeat thread keeps the session alive while the processing thread hangs.
4. More polls and (with a commit per batch) more commit round trips, and smaller fetches, so less throughput. For the usual case a few hundred is fine.

## Part C (offload)
The loop is: start the worker, `consumer.pause(consumer.assignment())`, `poll(500 ms)` until the worker is done, `consumer.resume(consumer.paused())`, then commit.

1. `poll()` resets the poll timer that `max.poll.interval.ms` measures. The heartbeat thread keeps sending heartbeats whatever happens, so the poll timer is the only thing that proves the processing thread is alive.
2. Without `pause()` the extra `poll()` would return **new records** while the previous batch is still being processed. They would pile up, and you would have to handle, commit and track them too. Paused partitions return nothing.
3. If the worker crashes, nobody notices unless you check its result: committing without checking loses the batch. Only commit offsets of records that were successfully processed, and handle the failure in the polling thread (retry, DLQ or stop). With several workers, commit only up to the lowest offset that is complete for the partition. Also pause/resume must be redone after a rebalance (paused state is not kept for partitions that were lost and reassigned).
4. Heartbeats come from a **background thread**, independent of `poll()` (since KIP-62). `session.timeout.ms` therefore only detects a dead process or network. `max.poll.interval.ms` is what detects a live process that is not polling. The log said "consumer poll timeout has expired", not "session timeout".
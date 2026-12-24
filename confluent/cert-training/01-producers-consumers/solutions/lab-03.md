# Solution: Lab 03

Numbers are from one laptop run, as an example of the shape.

## Part A (300 records/s, 1 KB, `acks=all`, second round of each)
| Configuration | avg latency | 50th | 99th | `batch-size-avg` | `records-per-request-avg` |
|---|---|---|---|---|---|
| `linger.ms=0`, `batch.size=16384` | 2.7 ms | 2 ms | 28 ms | ~1,400 B | ~1.3 |
| `linger.ms=20`, `batch.size=262144` | 15.7 ms | 16 ms | 29 ms | ~6,800 B | ~6.6 |

1. `linger.ms=0` has the lower median (about 2 ms against about 16 ms). The difference is almost exactly `linger.ms`: the producer waits up to 20 ms to fill the batch, and at 300 records/s it sees about 6 records in that time.
2. About 6.8 KB, nowhere near 256 KB. At 300 records/s the batch can never fill before the 20 ms are up, so **`linger.ms` decides the batch size**, not `batch.size`. A big `batch.size` is only an upper bound.
3. No. In the first, un-warmed run the 99th percentile for `linger.ms=0` was 247 ms, far above the 20 ms configuration. In the second run it was 28 ms, the same as the other. The 99th percentile is dominated by warm-up and outliers at this volume. The robust findings are the **median and average latency** (lower with `linger.ms=0`) and the **batch size** (larger with `linger.ms=20`). Under light load you pay latency for batching and gain little; the gain appears under heavy load, where batches fill anyway.

## Part B (30,000 orders = 120,000 records, 1,500 orders/s, leader stopped mid-run)
| | `enable.idempotence=false` | `enable.idempotence=true` |
|---|---|---|
| Records in the topic | 120,008 | 120,000 |
| `outOfOrder` | 6 | 0 |
| `duplicates` | 2 | 0 |
| Producer log | `NOT_LEADER_OR_FOLLOWER`, retrying | 9 retry warnings, no damage |

Example from the failing run: `order-15869 got CREATED after READY (offset 63520)`.

Your numbers will differ, and sometimes a run shows nothing. It is a race.

1. See the table. Without idempotence you get reordered statuses and extra records; with it, none.
2. The leader died with several batches in flight on the one connection. They failed together and were re-queued. Batches that had already been accepted before the failure stayed in the log, and the retried ones were appended **after** them, or in reverse order among themselves. A batch of an order's statuses can land behind a later batch.
3. `retries`, default `Integer.MAX_VALUE` (2147483647). The real limit is `delivery.timeout.ms` (default 120 s).
4. `enable.idempotence`. The broker tracks a producer ID and a sequence number per partition, so it discards a retried batch it already has and keeps the batches in sequence order, with up to 5 in flight. It costs a little bookkeeping and requires `acks=all`.
5. With one request in flight, batches cannot overtake each other, so order is kept, but you still get duplicates, and throughput drops because you wait for each batch. Idempotence solves both without that loss.

## Exam takeaways
* Without idempotence, retries + more than 1 in flight = possible reordering and duplicates.
* `linger.ms` adds latency under light load; `batch.size` is a cap, not a target.

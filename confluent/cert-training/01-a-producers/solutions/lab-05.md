# Solution: Lab 05

Example from one run. Offsets and order IDs will differ on your machine; the **pattern** is what matters.

## Part A
Unfinished starter in `abort` mode: `Sent ...` then `nothing was committed or aborted`. The record is written normally and is visible to every reader.

The finished program is in [`TransactionalOrderProducer.java`](./TransactionalOrderProducer.java). The calls, in order:
`transactional.id` property, `initTransactions()` once, then per transaction `beginTransaction()`, the `send`s, and `commitTransaction()` or `abortTransaction()`. Fatal exceptions (`ProducerFencedException`, `OutOfOrderSequenceException`, `AuthorizationException`) mean the producer must be closed. Any other `KafkaException` means abort the transaction and try again.

## Part B
Sequence: starter record (non-transactional), one committed transaction, one aborted transaction.

| `orders-tx` offset | What it is | `read_uncommitted` | `read_committed` |
|---|---|---|---|
| 0 | starter record (no transaction) | yes | yes |
| 1 | committed order | yes | yes |
| 2 | commit marker | no | no |
| 3 | aborted order | **yes** | **no** |
| 4 | abort marker | no | no |

`GetOffsetShell` printed `orders-tx:0:5` and `payments-tx:0:5`.

1. `read_uncommitted` (the **default** for consumers) shows everything including the aborted record. `read_committed` hides records of aborted transactions. Non-transactional records are visible to both.
2. **Control markers.** Every transaction ends with a commit or abort marker record written to every partition it touched. The consumer never returns them, but they use offsets, so offsets are not contiguous and the end offset is higher than the number of visible records.
3. Yes. Both topics were written in the same transaction, so a `read_committed` consumer sees an order and its payment, or neither.

## Part C
| Moment | `read_committed` shows | `read_uncommitted` shows |
|---|---|---|
| `svc-A` open, `svc-B` committed (offset 6) | offsets 0, 1 only (and earlier committed ones) | also 3 (aborted), 5 (A, open) and **6** (B) |
| after `svc-A` committed | 1, 5, 6 | everything |

1. **No.** `svc-B`'s record was committed but invisible until `svc-A` finished.
2. The **last stable offset (LSO)**: the offset of the first record of the earliest transaction that is still open. A `read_committed` consumer can only read below it, so one slow or stuck transaction holds back everything after it in that partition, including other producers' committed data.
3. Consumers lag behind. The broker aborts the transaction when `transaction.timeout.ms` expires (producer setting, default 60,000 ms, capped by the broker's `transaction.max.timeout.ms`). Keep transactions short.

## Part D
Output of the first instance: `FATAL, producer must be closed: ProducerFencedException: There is a newer producer with the same transactionalId which fences the current one.`

1. It is **fenced**: `ProducerFencedException`. The second instance's `initTransactions()` bumps the producer epoch for that `transactional.id`, so the older producer is rejected from then on.
2. They were **aborted** by the second instance's `initTransactions()`: in the example, offset 9 was visible to `read_uncommitted` and invisible to `read_committed`. The second instance's own record (offset 11) was committed and visible.
3. A "zombie": an instance that is paused (long GC, network partition) and comes back after another instance has taken over. Without fencing it could write duplicates or finish a stale transaction.
4. The `transactional.id` identifies a **logical producer** and must stay the same across restarts of that producer, so the new instance can fence the old one and finish or abort its work. Two instances that run at the same time must have **different** ids, otherwise they fence each other. In a consume-transform-produce app the id is usually tied to the input partition being processed.

## Part E
`ConfigException: Cannot set a transactional.id without also enabling idempotence.` The producer is never created. Transactions need the idempotent producer (so `acks=all`, retries and at most 5 in flight, as in Lab 01).

## Exam takeaways
* A transaction is an atomic write across partitions and topics. It does not by itself give end-to-end exactly-once: the consumer must use `read_committed`, and a consume-transform-produce app commits its consumed offsets inside the transaction with `sendOffsetsToTransaction`.
* `isolation.level` defaults to `read_uncommitted`.
* Commit and abort markers take offsets, so offset gaps are normal.
* An open transaction holds back the LSO for `read_committed` readers.
* Same `transactional.id` means the newer producer fences the older one.

# Solution: Lab 02

Numbers below are from one laptop run, as an example of the **shape**, not as targets.

## Part B (warmed up, second round, 50,000 records of 1 KB)
| acks | records/sec |
|---|---|
| 0 | ~29,000 |
| 1 | ~27,700 |
| all | ~23,700 |

The order was the same in every warmed-up round. The gaps between `acks=0` and `acks=1` were small on some rounds and large on others. The first, un-warmed run was misleading (`acks=0` and `acks=1` were almost equal).

`acks=0` does not wait, so its latency does not include a broker round trip. Do not read its latency as "faster delivery".

## Part C
* After stopping `kafka-3`: `Isr` has 2 brokers for every partition. With `min.insync.replicas=2`, `acks=all` still works.
* After `min.insync.replicas=3` and `acks=all` with default retries, the producer logs warnings like
  `Got error produce response ... retrying (2147483646 attempts left). Error: NOT_ENOUGH_REPLICAS`
  and then, after `delivery.timeout.ms` (10 s), every record fails with
  `TimeoutException: Expiring 15 record(s) for coffee-shop-orders-durability-2:10000 ms has passed since batch creation`. Result: `0 records sent`.
* With `retries=3`, the retries run out first and the final error is
  `NotEnoughReplicasException: Messages are rejected since there are fewer in-sync replicas than required.`
* `acks=1` in the same state: all 2,000 records sent, at ~500 records/s, with normal latency. It never looks at the ISR.

## Questions
1. Step 4 (default retries): final error `TimeoutException`; `NOT_ENOUGH_REPLICAS` is only visible in the `WARN` retry lines. Step 5 (`retries=3`): final error `NotEnoughReplicasException`. The error is retriable, so the producer keeps retrying until retries or `delivery.timeout.ms` run out. Whichever runs out first decides the exception you get.
2. No. `acks=1` is satisfied by the leader alone. The records exist on fewer copies than you wanted, and if the leader dies before followers catch up, they are lost. It is silent.
3. `NotEnoughReplicasAfterAppendException`: the leader had already appended the record when the ISR dropped below the minimum. The producer sees an error, but the record may be in the log. A retry without idempotence can therefore write it a **second** time (a duplicate). `NotEnoughReplicasException` is raised **before** the append, so nothing was written. It is hard to trigger on purpose, so you do not need to reproduce it.
4. "Blocks" is loose. The leader **rejects** the write with a retriable error. The producer retries until retries or `delivery.timeout.ms` (default 2 minutes) are exhausted, so the *application* sees a delay, then a failure.

## Exam takeaways
* `min.insync.replicas` only matters with `acks=all`.
* RF=3, `min.insync.replicas=2`, `acks=all`: one broker can be down.
* The error you see can be a `TimeoutException` even when the cause was `NotEnoughReplicas`.

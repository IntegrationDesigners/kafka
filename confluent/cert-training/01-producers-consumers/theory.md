# Theory: Producers

Only what the exam and the labs need. Client version matters here: the behaviour below is for the Java client 3.x (the labs use 3.6.1).

## Idempotent producer
* **What it does:** the broker detects duplicates caused by producer retries (it tracks a producer ID and a sequence number per partition), so a retried batch is written once. It also keeps order across retries.
* **Defaults:** since Kafka 3.0, `enable.idempotence=true` is the default, **if** nothing conflicts.
* **Required settings when it is on:** `acks=all`, `retries > 0`, `max.in.flight.requests.per.connection <= 5`.

| You set | Idempotence | Result (client 3.x) |
|---|---|---|
| `enable.idempotence=true` **explicitly** + a conflicting setting | on | **`ConfigException`** at producer creation |
| `enable.idempotence` **not set** + a conflicting setting | off | Producer starts; the client **silently disables** idempotence and logs it at `INFO` |
| `enable.idempotence=false` | off | Nothing is validated; you get duplicates and reordering risks back |

Rule of thumb: *explicit true plus conflict fails loudly; unset plus conflict degrades quietly.* In Kafka 4.0 some of the quiet cases become errors, so the client log warns you.

`delivery.timeout.ms` must be at least `linger.ms + request.timeout.ms`. That check is separate from idempotence and always applies.

## `acks` and `min.insync.replicas` (recap of Module 00)
| `acks` | Producer waits for | Can lose data? | Can it be rejected for a small ISR? |
|---|---|---|---|
| `0` | nothing | yes, silently | no |
| `1` | the leader | yes, if the leader dies before followers copy | no |
| `all` | every replica in the ISR, and the ISR must have >= `min.insync.replicas` | no (while the ISR is healthy) | yes |

* **`NotEnoughReplicasException`**: the ISR is already below `min.insync.replicas`, so the leader refuses the write.
* **`NotEnoughReplicasAfterAppendException`**: the leader appended the record, then the ISR dropped below the minimum before the acknowledgement. The producer sees an error even though the record may be in the log. Both are **retriable**, so a retry after the second one can create a duplicate unless idempotence is on.
* Both are retriable, so with the default `retries` the producer keeps trying until `delivery.timeout.ms`. What you see in the end is a **`TimeoutException`** ("Expiring N record(s) ... has passed since batch creation"). The real `NotEnoughReplicasException` only surfaces when retries run out first (for example `retries=3`).

## Retries, in-flight requests and ordering
* `max.in.flight.requests.per.connection` is how many unacknowledged requests the producer may have per broker connection.
* **Without idempotence and with in-flight > 1:** if batch N fails and is retried while batch N+1 already succeeded, the records end up in the log in the order N+1, N: **reordering**. A retry can also write a batch twice: **duplicates**.
* **With idempotence:** sequence numbers let the broker reject duplicates and keep order, with up to 5 in flight.
* Old advice "set in-flight to 1 to keep order" still works but costs throughput. Idempotence is the better answer.

## Batching: `linger.ms` and `batch.size`
* The producer collects records per partition into a batch and sends it when the batch is **full** (`batch.size`, bytes) **or** `linger.ms` has passed, whichever happens first.
* `linger.ms=0` (default in 3.x): send as soon as possible. Lowest latency, smallest batches, more requests.
* `linger.ms=20`: wait up to 20 ms to fill the batch. Bigger batches, fewer requests, better compression, **about 20 ms more latency per record** under light load.
* Under light load a large `batch.size` is never reached, so `linger.ms` decides the batch size and the added latency.
* Useful metrics: `batch-size-avg`, `records-per-request-avg`, `record-send-rate`, `request-latency-avg`, `compression-rate-avg`, `outgoing-byte-rate`.

## Compression
* Set with `compression.type`: `none`, `gzip`, `snappy`, `lz4`, `zstd`.
* The **producer** compresses a whole batch. The broker stores it as is (default `compression.type=producer` on the broker/topic), and the consumer decompresses.
* Bigger batches compress better, so `linger.ms` and `batch.size` change the ratio.
* `compression-rate-avg` is **compressed size divided by original size**: **lower is better**.
* Typical trade-off: `lz4` and `snappy` are fast with a moderate ratio, `zstd` gives a strong ratio at moderate CPU, `gzip` costs the most CPU. Always measure on your own data. The labs show a case where the usual ranking does not hold.

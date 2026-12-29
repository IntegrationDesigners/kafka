# Solution: Lab 04 (poison pills, DLQ and `read_committed` lag)

The finished tool is [`PaymentProcessor.java`](./PaymentProcessor.java). Results are from a real run on the local cluster (kafka-clients 3.6.1).

## Part A (`strict`)
```text
OK  offset 0 {"orderId":"p-1","amount":1.5}
OK  offset 1 {"orderId":"p-2","amount":3.0}
POISON PILL at payments-json-0 offset 2: Error deserializing key/value for partition payments-json-0 at offset 2. If needed, please seek past the record to continue consumption.
POISON PILL ... offset 2   (the same, every time)
STUCK: poll() throws at the same offset every time.
```
`kafka-consumer-groups --describe`: `CURRENT-OFFSET 2`, `LOG-END-OFFSET 10`, `LAG 8`.

1. Offset 2. Polling again fails at offset 2 again, because the consumer's position did not move past the bad record.
2. Committed offset 2, lag 8. Payments at offsets 3, 4, 6, 7 and 9 are valid but blocked, along with the two bad ones behind the first.
3. `RecordDeserializationException` (a `SerializationException`). It has `topicPartition()` and `offset()` for the bad record, so you can seek past it.
4. No. A partition belongs to one consumer of the group. Another consumer would take over after a rebalance and fail on the same record. Adding consumers does not help: it is a data problem, not a capacity problem.

## Part B
| Mode | ok | bad |
|---|---|---|
| `skip` | 7 (offsets 0,1,3,4,6,7,9) | 3 seen |
| `dlq` | 7 | 3 sent to `payments-dlq` |

DLQ content (headers, key, value):
```text
x-original-topic:payments-json,x-original-partition:0,x-original-offset:2,x-error:not valid JSON   p-3  garbage-3
x-original-topic:payments-json,x-original-partition:0,x-original-offset:5,x-error:not valid JSON   p-6  {"orderId":"p-6","amount":
x-original-topic:payments-json,x-original-partition:0,x-original-offset:8,x-error:not valid JSON   p-9  <payment><id>p-9</id></payment>
```

1. Both processed the 7 valid payments and saw 3 bad ones.
2. After `skip` only the console output of that run remains (and the original topic, until retention deletes it). Nobody can reprocess the bad records. The DLQ keeps value, key and a pointer to the origin.
3. If the consumer commits first and crashes before the DLQ send completes, the bad record is gone from the consumer's view (the offset moved on) and never reached the DLQ: **lost**. Sending first gives at-least-once into the DLQ (a crash causes a duplicate in the DLQ, not a loss).
4. A DLQ consumer or a person inspects, fixes and replays the record, or reports the problem to the producing team. `x-original-offset` (with the topic and partition) lets you find the record in the source topic, correlate it with the producer's logs, and make sure that a replay does not duplicate.
5. No. The record is fine and the failure is temporary. A DLQ would turn a short outage into 10 minutes of dead-lettered, out-of-order data. Retry with backoff in the consumer (pausing the partition so the poll loop keeps running, as in Lab 03), or send it to a **retry topic** with a delay, and only dead-letter after the retries are exhausted.

Note: with `dlq` mode the consumer reads strings and so cannot have a deserialization failure. With Avro or JSON Schema deserializers (Module 02) the same thing is done by reading `byte[]` and deserializing yourself inside a `try`, or by catching `RecordDeserializationException` as in `skip` and sending its record to the DLQ.

## Part C
| Moment | Messages read | `CURRENT-OFFSET` | `LOG-END-OFFSET` | `LAG` |
|---|---|---|---|---|
| after commit, abort, commit | 2 (`CREATED` x2) | 6 | 6 | 0 |
| `svc-2` open, `svc-3` committed | **0** | 6 | 9 | **3** |
| after `svc-2` finished | 2 | 10 | 10 | 0 |

1. Offsets 1, 3 and 5 are transaction commit and abort markers, and the aborted record from the second transaction takes an offset too. A `read_committed` consumer skips the aborted record and the markers, but its position moves past them. That is why the group reaches the end offset (6) although it only received 2 messages.
2. 0 messages received. The CLI reported a lag of 3: offset 6 is the held record of `svc-2`, 7 is the committed record of `svc-3`, and 8 is its marker. The consumer is not slow: it is **not allowed past the LSO** (offset 6), because the transaction of `svc-2` is still open, even though `svc-3`'s record behind it is committed.
3. A slow consumer has records to read and works through them (its `CURRENT-OFFSET` grows, `records-consumed-rate` > 0). A consumer behind an open transaction receives **nothing**, `CURRENT-OFFSET` stays at the LSO and the lag is constant or grows. Check the group's `isolation.level` (`read_committed`) and look for a producer with a long-open transaction. The consumer's own `records-lag-max` is measured against the LSO (see the theory), so it looks fine; the CLI compares with the log end offset.
4. When `svc-2` committed its transaction, the consumer read both its own record and `svc-3`'s record, and the group's offset moved to 10, lag 0.
5. `transaction.timeout.ms` on the producer (default 60 000 ms, sent to the broker) and `transaction.max.timeout.ms` on the broker (default 15 minutes, the highest value a producer may ask for). After the timeout the broker aborts the transaction. A hung transactional producer therefore blocks `read_committed` consumers for up to the transaction timeout.
# Quiz answers: Consumers

Section numbers refer to [`theory.md`](../theory.md).

1. **B.** Within a group each partition goes to at most one consumer, so 3 consumers read and 2 are idle. The partition count caps the useful parallelism. (Theory 1)
2. **A.** The default list is `[RangeAssignor, CooperativeStickyAssignor]`. The group uses the first assignor every member supports, which is Range, an eager assignor, until every member has dropped `RangeAssignor`. (Theory 1)
3. **C.** The heartbeat thread keeps the **session** alive, so the coordinator does not evict it. The `max.poll.interval.ms` check is done by the consumer itself: it leaves the group, a rebalance follows, and the next commit fails with `CommitFailedException`. B is the case of a process that dies or loses the network. (Theory 2)
4. **C.** The batch must be processed inside the interval, so make the batch smaller (or make the processing faster). A and B concern heartbeats and the session, not the time between polls. Raising `max.poll.interval.ms` would also stop the rebalances, but it keeps a really hung consumer in the group longer, which is why the theory says it hides bugs. D changes commits, not liveness. (Theory 2)
5. **B.** With static membership, a restart that rejoins within `session.timeout.ms` gets the same partitions back and triggers no rebalance. C only happens with two **live** consumers sharing the id (the older one is fenced with `FencedInstanceIdException`). (Theory 2)
6. **C.** The committed offset is the offset of the **next** record to read: last processed + 1. (Theory 3)
7. **C.** `auto.offset.reset` applies only when the group has no committed offset or the committed offset is out of range. It is not a "restart from" setting. (Theory 3)
8. **B.** Auto-commit commits the offsets returned by the previous `poll()` regardless of whether your threads finished with them. Handing off the work breaks the at-least-once guarantee, so a crash can lose records. A is the usual failure of at-least-once when processing is synchronous. (Theory 3)
9. **B.** A retried `commitAsync()` could land after a newer commit and move the offset backwards. That is why the common pattern is `commitAsync()` in the loop and a final `commitSync()` on shutdown and in `onPartitionsRevoked`. (Theory 3)
10. **B.** `RecordDeserializationException` carries `topicPartition()` and `offset()`. Log or dead-letter the record, then `seek(partition, offset + 1)`. Otherwise `poll()` fails at the same record forever and the partition makes no progress. (Theory 3, poison pills)
11. **B.** A `read_committed` consumer reads only up to the **last stable offset**, the first offset of the earliest open transaction, even if later records are already committed. (Theory 4; the producer side is in [Module 01-a, Lab 05](../../01-a-producers/lab-05.md))
12. **B.** Committed offsets of an empty group expire after `offsets.retention.minutes` (7 days by default). With no committed offset, `auto.offset.reset` decides, and `latest` skips what was produced in the meantime. D would happen with `none`. (Theory 3)

## Score yourself
10-12 correct: ready for the labs. 7-9: reread theory sections 2 and 3. Below 7: reread the whole theory before the labs.

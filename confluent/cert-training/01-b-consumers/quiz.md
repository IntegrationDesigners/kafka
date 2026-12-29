# Quiz: Consumers

Exam style: one correct answer unless it says otherwise. Answers: [`solutions/quiz-answers.md`](./solutions/quiz-answers.md). Questions follow [theory.md](./theory.md): assignment (1-2), liveness (3-5), offsets and delivery (6-10), transactions and lag (11-12).

**1.** A topic has 3 partitions. A consumer group with one `group.id` has 5 running consumers. How many of them receive records?
- A. 5, the partitions are shared
- B. 3
- C. 1, the group leader
- D. 2

**2.** All consumers in a group use the default `partition.assignment.strategy` of the 3.x client. Which assignor and which rebalance protocol does the group use?
- A. `RangeAssignor`, eager
- B. `CooperativeStickyAssignor`, cooperative
- C. `RoundRobinAssignor`, eager
- D. `StickyAssignor`, cooperative

**3.** A consumer is alive and its heartbeat thread keeps running, but its processing loop hangs and `poll()` is not called for longer than `max.poll.interval.ms`. What happens?
- A. Nothing, heartbeats keep it in the group indefinitely
- B. The coordinator evicts it after `session.timeout.ms`
- C. The consumer leaves the group itself, a rebalance follows, and its next commit fails with `CommitFailedException`
- D. The broker kills the connection and the consumer restarts automatically

**4.** Processing one batch of 500 records takes about 8 minutes, and the default `max.poll.interval.ms` is 5 minutes. The group keeps rebalancing. What is the best first fix?
- A. Raise `session.timeout.ms`
- B. Lower `heartbeat.interval.ms`
- C. Lower `max.poll.records` so a batch is processed within the interval
- D. Set `enable.auto.commit=false`

**5.** A consumer with `group.instance.id=orders-1` is restarted and rejoins 20 seconds later. `session.timeout.ms` is 45,000. What happens?
- A. A full rebalance, as always on a restart
- B. It gets its previous partitions back and no rebalance is triggered
- C. It is rejected, because the `group.instance.id` is already registered
- D. It joins as a new member and gets different partitions

**6.** A consumer has processed the record at offset 41 of a partition. Which offset should it commit?
- A. 40
- B. 41
- C. 42
- D. The offset of the log end

**7.** A group has committed offsets for a topic, and its consumers are restarted with `auto.offset.reset=earliest`. Where do they start reading?
- A. At the beginning of the log
- B. At the end of the log
- C. At the committed offsets, because `auto.offset.reset` only applies when there is no valid committed offset
- D. At offset 0 of each partition they were assigned before

**8.** With `enable.auto.commit=true`, a consumer hands every polled record to a thread pool and calls `poll()` again at once. What is the risk?
- A. Duplicates only, never loss
- B. Offsets may be committed for records the thread pool has not finished, so a crash can **lose** them
- C. The auto-commit never happens
- D. `CommitFailedException` on every poll

**9.** Why does `commitAsync()` not retry a failed commit?
- A. Retries are only available with `commitSync()` for historic reasons
- B. A retry could overwrite a newer, successful commit with an older offset
- C. The broker rejects duplicate commits
- D. Retries would break `auto.offset.reset`

**10.** A record cannot be deserialised, and `poll()` throws `RecordDeserializationException` every time. What must the application do to make progress?
- A. Nothing, the next `poll()` skips it
- B. Log or dead-letter the record, then `seek` the partition to `offset + 1` (or beyond)
- C. Commit offset 0
- D. Increase `max.poll.records`

**11.** A producer has an open transaction on a partition, while other producers have already committed records after it. What does a `read_committed` consumer of that partition see?
- A. Everything that is committed, including the later records
- B. Nothing beyond the last stable offset, so the consumer looks stuck until the transaction completes
- C. Aborted and committed records
- D. An error

**12.** A group has been empty for 8 days, with `auto.offset.reset=latest` and default broker settings. A consumer of that group starts again. What happens?
- A. It resumes from its committed offsets
- B. The committed offsets have expired (`offsets.retention.minutes`), so `auto.offset.reset=latest` applies and it skips everything produced meanwhile
- C. It starts at the beginning of the log
- D. It fails with `NoOffsetForPartitionException`

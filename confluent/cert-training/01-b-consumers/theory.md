# Theory: Consumers

Only what the exam and the labs need, organised around **failure modes**. Defaults are those of the Java client 3.6.1, the version the labs use (they were read from `ConsumerConfig`, not from memory).

## 1. Ownership and assignment

* A **consumer group** is the set of consumers that share one `group.id`. Within a group, each partition is read by **at most one** consumer. Different groups are independent and each gets every record.
* **Idle consumers:** with 3 partitions and 5 consumers in a group, 2 consumers read nothing. The number of partitions is the upper limit of useful parallelism.
* One consumer can read several partitions. Ordering is guaranteed **per partition** only, never across the partitions of one consumer.
* The **group coordinator** is a broker: the leader of the `__consumer_offsets` partition that `group.id` hashes to. It tracks members, runs rebalances and stores committed offsets. One member (the group leader) computes the assignment, using the assignor all members agree on.

### Assignors (`partition.assignment.strategy`)
| Assignor | Behaviour | Trade-off |
|---|---|---|
| `RangeAssignor` | Per topic, gives each consumer a contiguous range of partitions | Same partition numbers of different topics go to the same consumer (good for **co-partitioned joins**), but can be **skewed** when the count does not divide evenly across many topics |
| `RoundRobinAssignor` | Spreads all partitions of all topics one by one | Even, but breaks co-partitioning |
| `StickyAssignor` | Even, and keeps as many existing assignments as possible | Less movement on a rebalance. **Eager** protocol |
| `CooperativeStickyAssignor` | Same as sticky | Supports the **cooperative** protocol |

The default is `[RangeAssignor, CooperativeStickyAssignor]`. The first one every member supports wins, so the group uses **Range (eager)** until every member has dropped `RangeAssignor`. That is the rolling-upgrade path to cooperative rebalancing.

### Eager vs cooperative rebalancing
* **Eager (stop-the-world):** every member gives up **all** its partitions, rejoins, and gets a new assignment. Nobody processes during that time, even partitions that end up with the same consumer.
* **Cooperative (incremental):** only the partitions that must **move** are revoked, in a second round. The others keep running.
* A rebalance is triggered by: a member joining, a member leaving or being evicted, a topic's partition count changing, or a regex subscription matching new topics.

## 2. Liveness vs membership

Two separate clocks decide whether a member stays in the group:

| Setting | Default | Watches | Who checks |
|---|---|---|---|
| `heartbeat.interval.ms` | 3,000 | how often the background thread sends a heartbeat | consumer |
| `session.timeout.ms` | 45,000 | no heartbeat for this long, the member is declared dead | **coordinator** |
| `max.poll.interval.ms` | 300,000 | the time allowed **between two `poll()` calls** | **consumer** itself |
| `max.poll.records` | 500 | records returned by one `poll()` | consumer |

* **Process dies or loses the network:** heartbeats stop, the coordinator evicts it after `session.timeout.ms`.
* **Process is alive but stuck or slow:** heartbeats keep flowing (a separate thread), so the session never expires. If `poll()` is not called within `max.poll.interval.ms`, the consumer **leaves the group itself**, a rebalance follows, and its next commit fails with `CommitFailedException`.
* Rule of thumb: `heartbeat.interval.ms` is at most one third of `session.timeout.ms`.
* **Why "just raise it" hides bugs:** a larger `max.poll.interval.ms` keeps a hung consumer in the group longer, so its partitions are stuck for that long. Prefer smaller batches (`max.poll.records`) or moving slow work off the poll thread, and keep the poll loop short.
* **Rebalance storm:** consumers that repeatedly exceed `max.poll.interval.ms` leave, rejoin and trigger a rebalance each time, which pauses everyone.

### Static membership
* Set a unique `group.instance.id` per consumer instance. A restart that rejoins **within `session.timeout.ms`** gets the **same partitions back and triggers no rebalance**.
* Raise `session.timeout.ms` for static members, so a planned restart fits inside it. The trade-off is slower detection of a really dead instance.
* Two live consumers with the same `group.instance.id`: the older one is fenced (`FencedInstanceIdException`).
* A `KafkaConsumer` is **not thread-safe**: one thread per consumer. `wakeup()` is the only method you may call from another thread.

## 3. Offsets and delivery semantics

* The **committed offset** is the offset of the **next record to read**, that is **last processed + 1**. It is stored in `__consumer_offsets`, keyed by (group, topic, partition). The **position** is where this consumer will read next in memory. Committed and position differ until you commit.
* **`auto.offset.reset`** (default `latest`) applies **only** when there is no committed offset for the group, or the committed offset is out of range (for example, deleted by retention). It does not apply otherwise.

| Value | Effect |
|---|---|
| `latest` | start at the end, new records only |
| `earliest` | start at the beginning of the log |
| `none` | throw (`NoOffsetForPartitionException` / `OffsetOutOfRangeException`) |

* Committed offsets of an **empty group** expire after `offsets.retention.minutes` (broker, default 7 days). After that, `auto.offset.reset` applies again.

### Committing
| Style | What happens | Delivery |
|---|---|---|
| `enable.auto.commit=true` (default) | Every `auto.commit.interval.ms` (5,000), **inside `poll()`**, the offsets returned by the **previous** `poll()` are committed | **At-least-once**, as long as you finish processing a batch before the next `poll()`. **Loss** if you hand records to another thread and it has not finished when the commit happens |
| `commitSync()` after processing | Blocks, retries on retriable errors | At-least-once, simple, slower |
| `commitAsync()` | Does not block, **does not retry** (a retry could overwrite a newer commit) | At-least-once, faster; failure only visible in the callback |
| Commit **before** processing | Offset advances first | **At-most-once**: a crash loses the batch |

Common pattern: `commitAsync()` inside the loop, and a final `commitSync()` on shutdown and in `onPartitionsRevoked`, so the last offsets are not lost.

* **At-least-once** means duplicates are possible after a crash between processing and commit. Make the processing idempotent, or deduplicate.
* **Exactly-once** (consume-transform-produce) needs a transactional producer that commits the consumed offsets in the same transaction (`sendOffsetsToTransaction`) and `isolation.level=read_committed`. See [Module 01-a Producers, theory](../01-a-producers/theory.md#transactions).

### Poison pills
A record that your code cannot process (for example, it cannot be deserialised) will be returned again and again if you never move past it.
* A deserialisation failure surfaces from `poll()` as `RecordDeserializationException`. Its `topicPartition()` and `offset()` tell you which record. **Log or dead-letter it, then `seek(partition, offset + 1)`**, otherwise `poll()` fails at the same record forever and the partition makes no progress.
* For a processing failure: retry a limited number of times, then publish the record to a **dead letter topic (DLQ)** with the error in a header, commit, and carry on. Never block the partition on one record.

## 4. Transactions and lag

* `isolation.level` defaults to `read_uncommitted`: the consumer sees committed, aborted and open transactional records. `read_committed` hides aborted records and stops at the **last stable offset (LSO)**, the first offset of the earliest open transaction.
* Because of the LSO, **one open transaction makes a `read_committed` consumer look stuck**, even though other records after it are committed. The consumer's own lag metrics (`records-lag-max`) are measured against the LSO when `isolation.level=read_committed`; `kafka-consumer-groups` compares with the log end offset.
* **Lag** is `log-end-offset - committed offset` per partition. Look at it with the CLI: `kafka-consumer-groups --bootstrap-server ... --describe --group <group>` (columns `CURRENT-OFFSET`, `LOG-END-OFFSET`, `LAG`, plus the member). Watch it together with the consumer metrics: `records-lag-max` (worst partition), `fetch-rate`, `records-consumed-rate` and `commit-latency-avg`.
* Growing lag with healthy consumers means they are too slow (add consumers, up to the partition count, or speed up processing). Growing lag with frequent rebalances points to `max.poll.interval.ms` problems.

## Quick reference (client 3.6.1 defaults)
| Setting | Default |
|---|---|
| `enable.auto.commit` | `true` |
| `auto.commit.interval.ms` | 5,000 |
| `auto.offset.reset` | `latest` |
| `isolation.level` | `read_uncommitted` |
| `heartbeat.interval.ms` | 3,000 |
| `session.timeout.ms` | 45,000 |
| `max.poll.interval.ms` | 300,000 |
| `max.poll.records` | 500 |
| `fetch.min.bytes` / `fetch.max.wait.ms` | 1 / 500 (the broker answers when either is reached) |
| `max.partition.fetch.bytes` / `fetch.max.bytes` | 1 MB / 50 MB |
| `group.instance.id` | `null` (dynamic membership) |
| `partition.assignment.strategy` | `[RangeAssignor, CooperativeStickyAssignor]` |

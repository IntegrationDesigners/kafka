# Solution: Lab 02 (offsets, commits, duplicates and lost records)

The finished tool is [`OffsetLab.java`](./OffsetLab.java). Results below are from a real run on the local cluster (kafka-clients 3.6.1, 200 records, 50 per poll, crash after 120 records). The duplicate and missing counts for `after` and `before` are stable. The `auto` count depends on timing.

## Part B

| Mode | Committed offset after the crash | lines in the log | duplicates | missing | Semantic |
|---|---|---|---|---|---|
| `after` | 100 | 220 | 20 (offsets 100 to 119) | 0 | at-least-once |
| `before` | 150 | 170 | 0 | 30 (offsets 120 to 149) | at-most-once |
| `auto` | 100 | 220 | 20 | 0 | at-least-once, timing-dependent |

**Prediction.** Batches are 0-49, 50-99 and 100-149, and the crash is 20 records into the third batch. `after` has committed the first two batches (offset 100), so the restart re-reads 100 to 119. `before` has already committed the whole third batch (150) when the crash happens, so 120 to 149 are never processed.

1. `CURRENT-OFFSET` is the **committed** offset, which is the offset of the **next** record to read (last processed + 1), at the point of the last commit. It is 100 or 150 here because commits happen per batch: the 20 records processed after the last commit are not covered. It is not 120 because the consumer never got the chance to commit after record 119.
2. `after` and `auto` gave duplicates (at-least-once), `before` gave missing records (at-most-once). For payments use commit-after-processing, and make the processing **idempotent** (for example a unique key on the order id in the database, or an upsert), because duplicates are possible. Exactly-once across Kafka needs transactions (read-process-write with `sendOffsetsToTransaction`) or an idempotent sink.
3. `auto` committed at the start of a `poll()` when `auto.commit.interval.ms` (1 s here) had passed, covering the records returned by the **previous** poll. Here that was offset 100, so 20 duplicates, the same as `after`. With another crash point or another machine speed the number varies: it is at most one batch plus what was processed since the last auto-commit. What is stable: with processing in the polling thread, auto-commit does not lose records. It loses them when the processing is handed to another thread (the consumer thinks the records are done as soon as the next `poll()` happens).
4. The crashed consumer never left the group. The new consumer joins, but the rebalance cannot finish until the dead member is evicted after `session.timeout.ms`. The tool uses 6 s (the default is 45 s). Until then nothing consumes the partition.
5. `commitAsync()`. It does not retry, because a retry could overwrite a newer commit with an older one, so pass a callback that logs failures, and let the next commit make up for a failed one. On shutdown (and on partition revocation) call `commitSync()` once, because it retries on recoverable errors and blocks until the broker confirms, so the final position is not lost.

## Part C

1. New group (no committed offset):
   * `earliest`: read all 200 records.
   * `latest`: read 0 records (it starts at the end and waits for new data).
   * `none`: `NoOffsetForPartitionException: Undefined offset with no reset policy for partitions: [offsets-demo-0]`. Use `none` when starting at the wrong place is worse than not starting at all, so a human must choose where to begin (for example after a migration).
2. Committed offset 50, log start 100 (records 0 to 99 deleted):
   * `none`: `OffsetOutOfRangeException: Fetch position FetchPosition{offset=50, ...} is out of range`. It stops and tells you.
   * `earliest`: jumps to offset 100 and reads 100 records. Records 50 to 99 are **gone**, and the consumer gives no error: only a lag or a gap in your data would show it.
   * `latest`: jumps to the end and reads nothing: it silently skips every record that was still in the topic.
3. For orders: `none` (you notice) or `earliest` (you re-read as much as is left). A dashboard that only needs fresh data: `latest`.
4. No. It only applies when there is no committed offset, or the committed offset is out of range. A valid committed offset is always used.

## Part D

1. After `--to-offset 180`, `CURRENT-OFFSET 180`, `LOG-END-OFFSET 200`, `LAG 20`. A restarted consumer re-reads offsets 180 to 199.
2. The tool clamps the offset: `--to-offset 500` was reported (and, with `--execute`, set) as `200`, the log end. Do not rely on it: check the dry-run output before you execute, since a typo could move a group to the end and skip data.
3. It refuses: `Error: Assignments can only be reset if the group 'g-after' is inactive, but the current state is Stable.` Stop all consumers of the group first.
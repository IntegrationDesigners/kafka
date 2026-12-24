# Quiz answers: Fundamentals

1. **A.** Same key, same partition (if the partition count is unchanged), and a partition is ordered.
2. **B.** Within a group each partition goes to at most one consumer, so 2 consumers are idle.
3. **B.** Offsets are per partition and never reused.
4. **B.** The ISR (1) is below `min.insync.replicas` (2), so `acks=all` writes are rejected with `NotEnoughReplicas`.
5. **B.** `acks=1` only needs the leader. `min.insync.replicas` is not checked. This is exactly the risk you saw in Lab 03.
6. **B.** The ISR includes the leader.
7. **B.** The key to partition mapping changes (`hash % partitions`), which breaks per-key ordering for existing keys.
8. **B.** A record with a key and a `null` value is a tombstone.
9. **A.** Only ISR members can become leader. The price is that a partition can stay unavailable.
10. **A.** RF cannot exceed the number of brokers, and any value from 1 up to the broker count is allowed.

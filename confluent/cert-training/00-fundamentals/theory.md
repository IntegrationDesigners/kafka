# Theory: Fundamentals

Only what the exam and the labs need.

## Topics, partitions, offsets
* A **topic** is split into **partitions**. A partition is an append-only log.
* Each record gets an **offset**, a number that is unique **within its partition**. Offset 5 in partition 0 and offset 5 in partition 1 are different records.
* Kafka guarantees order **only within a partition**, never across the whole topic.
* The **key** decides the partition: `hash(key) % number_of_partitions` (murmur2 in the default partitioner). Same key, same partition, as long as the partition count does not change. Different keys can still share a partition.
* Murmur2 is a fast, non-cryptographic hash function. Apache Kafka's default key-based partitioning logic, it hashes a message key into a 32-bit integer, which is then mapped to a partition number.
* A record without a key is spread across partitions by the producer (sticky partitioning in recent clients).
* You can add partitions but never remove them. Adding partitions changes where keys map, which breaks per-key ordering for existing keys.

## Replication
* Each partition has a **replication factor** (RF) copies, spread over brokers. RF cannot be higher than the number of brokers.
* One replica is the **leader**. Producers and consumers talk to the leader. The others are **followers** that copy from it.
* The **ISR** (in-sync replicas) is the set of replicas, including the leader, that are caught up. If a follower falls behind or its broker dies, it leaves the ISR.
* If the leader dies, a new leader is elected **from the ISR**. `unclean.leader.election.enable=false` (the default) means an out-of-sync replica is never elected, so you trade availability for no data loss.

## Durability settings (producer + topic)
| Setting | Where | Meaning |
|---|---|---|
| `acks=0` | producer | Do not wait for any reply. Can lose data silently |
| `acks=1` | producer | Wait for the leader only. Lost if the leader dies before followers copy |
| `acks=all` | producer | Wait for all replicas **currently in the ISR** |
| `min.insync.replicas` | topic / broker | With `acks=all`, the minimum ISR size needed to accept a write. Below it, the producer gets `NotEnoughReplicas` |

Common safe combination: RF=3, `min.insync.replicas=2`, `acks=all`. It tolerates one broker down for both reads and writes.

`min.insync.replicas` only matters when `acks=all`. With `acks=1` the leader accepts writes even when the ISR is too small.

## Retention and compaction
* `cleanup.policy=delete` (default): old segments are deleted after `retention.ms` or when the log exceeds `retention.bytes`.
* `cleanup.policy=compact`: Kafka keeps at least the **latest value per key**. A record with a key and a `null` value (a **tombstone**) removes that key after compaction. Compaction is not instant, and the active segment is never compacted.

## Consumer groups (preview for module 01-b)
Within one group, each partition is read by at most one consumer. More consumers than partitions means some sit idle.

## Extra info on how keys work and Murmur2
When a producer sends a record with a key using Kafka's default partitioner:

* Kafka computes a Murmur2 hash of the serialized key bytes (Utils.murmur2(keyBytes)).
* It masks the result to a positive 31-bit integer (Utils.toPositive(hash)).
* It takes modulo numPartitions (positiveHash % numPartitions) to pick the target partition.

Why this matters in practice:

* Deterministic routing: Identical keys consistently land on the same partition (as long as the partition count stays unchanged).
* No cryptographic overhead: Unlike SHA-256, it is built for throughput and CPU efficiency rather than collision resistance against adversaries.
* Cross-client compatibility: Producers in other languages (or custom routers) need the same Murmur2 variant and bit-masking if they want to match Java's partition assignment.

Why "non-cryptographic" is a trade-off
* Good at: Uniform distribution across buckets, low latency, simple implementation.
* Not for: Passwords, signatures, integrity verification against tampering, or multi-tenant security boundaries where hash-flooding matters.
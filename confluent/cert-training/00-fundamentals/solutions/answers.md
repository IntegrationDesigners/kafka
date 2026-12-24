# Answers: Lab 01 and Lab 02

## Lab 01
1. Usually no. Kafka spreads leaders over brokers, so the load is balanced. Each partition's `Replicas` list starts with its preferred leader.
2. Yes. Records with the same key go to the same partition, and their offsets increase by 1 within it.
3. No. Order is guaranteed only inside a partition, so you may see the output grouped by partition. If you need order for an entity (a customer, an order), use its ID as the key.

With three keys and three partitions, one partition can stay empty. `GetOffsetShell` shows the end offset of each partition, and different keys can share a partition.

## Lab 02
1. The same partition every time (same key, same partition count). Offsets continue from where they were. They do not restart, because the log keeps growing.
2. No. Different keys may share a partition, so you can have more keys than partitions. A key maps to exactly one partition, but a partition holds many keys.
3. The mapping is `hash(key) % partitions`. With 3 partitions `alice` might map to 0. With 6 it can map to 0 or 3. That is why adding partitions can move keys.
4. A `Future<RecordMetadata>`. Without `.get()` (or a callback) the send is asynchronous, and a failure is never noticed. Production code uses a callback.

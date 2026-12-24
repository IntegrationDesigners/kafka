# Lab 02 (Level 2, Gaps): partitions from Java

**Goal:** write a producer that sends keyed records and prints the partition and offset the broker assigned.
**Needs:** the `orders` topic from [Lab 01](./lab-01.md).

## Task

Open [`PartitionDemo.java`](../java/src/main/java/training/module00/PartitionDemo.java) and finish the two `TODO`s:

1. Use `customers[i % 3]` as the record **key**.
2. **Send** the record and wait for the broker's answer to get a `RecordMetadata`.

Run it:

```powershell
cd confluent/cert-training/java
mvn -q compile exec:java "-Dexec.mainClass=training.module00.PartitionDemo" "-Dexec.args=orders"
```

Expected shape of the output (partitions may differ):

```
key=alice -> partition=0 offset=5
key=bob   -> partition=0 offset=6
key=carol -> partition=2 offset=4
...
```

## Questions

1. Run it twice. Does `alice` always get the same partition? Do the offsets continue or restart?
2. Do `alice` and `bob` have to be in different partitions? What does that mean for "one partition per key"?
3. Run it with a new topic that has **6** partitions, then check where `alice` lands. Why is it not guaranteed to be the same partition as before?
4. What does `send(record)` return **without** `.get()`? What is the risk of not checking the result?

## Hints
* `producer.send(record)` returns a `Future<RecordMetadata>`.
* `metadata.partition()` and `metadata.offset()` are already printed for you.

Solution: [`solutions/PartitionDemo.java`](./solutions/PartitionDemo.java) and [`solutions/answers.md`](./solutions/answers.md).

## Cloud variant
See [cloud-track.md](./cloud-track.md).

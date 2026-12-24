# Lab 01 (Level 1, Guided): topics, keys and partitions

**Goal:** create a replicated topic, produce keyed records, and see which partition each lands in.
**Needs:** the environment running ([setup](../environment/setup.md)).

All commands run from PowerShell. They use `podman exec kafka-1 ...` because the Kafka tools are inside the broker container.

## 1. Create a topic

```powershell
podman exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --create --topic orders --partitions 3 --replication-factor 3
podman exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --describe --topic orders
```

Look at the `--describe` output. For each partition find the `Leader`, `Replicas` and `Isr`.

**Question 1:** Are all three partitions led by the same broker? Why or why not?

## 2. Produce keyed records

```powershell
"alice:o1","bob:o2","alice:o3","carol:o4" | podman exec -i kafka-1 kafka-console-producer --bootstrap-server kafka-1:29092 --topic orders --property parse.key=true --property key.separator=:
```

## 3. Read them back with partition and offset

```powershell
podman exec kafka-1 kafka-console-consumer --bootstrap-server kafka-1:29092 --topic orders --from-beginning --timeout-ms 8000 --property print.key=true --property print.partition=true --property print.offset=true
```

(The `TimeoutException` at the end is expected: `--timeout-ms` stops the consumer.)

**Question 2:** Do both `alice` records share a partition? Are their offsets increasing?
**Question 3:** Is the order of records across *all* partitions the order you sent them in? What does that tell you about ordering guarantees?

## 4. Check how full each partition is

```powershell
podman exec kafka-1 kafka-run-class kafka.tools.GetOffsetShell --bootstrap-server kafka-1:29092 --topic orders
```

The output is `topic:partition:end-offset`. 

## 5. Look at it in Kafdrop

Open http://localhost:9000, choose `orders`, and view the messages of each partition.

## Check yourself
* You can explain why records with the same key are read in order.
* You can find the leader and ISR of a partition.
* You know that offsets belong to a partition.

Next: [Lab 02](./lab-02.md).

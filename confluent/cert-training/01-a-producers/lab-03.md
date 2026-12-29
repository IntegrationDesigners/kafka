# Lab 03 (Level 3, Problem): batching latency and ordering on retry

**Scenario:** the coffee-shop order service sends four status events per order (`CREATED`, `PAID`, `PREPARING`, `READY`). Support reports that some orders show `READY` before `CREATED`, and some statuses appear twice. You need to (A) understand what batching costs in latency, and (B) reproduce the reordering and prove the fix.

**Needs:** the 3-broker environment. **Rule:** stop only **one** broker at a time.

```powershell
$k = 'kafka-1:29092'
cd confluent/cert-training/java
mvn -q compile
```

## Part A: latency vs batching

1. Create a topic: `coffee-shop-orders-batching`, 3 partitions, replication factor 3, `min.insync.replicas=2`.
2. Run the perf test at a **light** load (300 records/s, 1 KB each), with `--print-metrics`, for two configurations:
   * `linger.ms=0`, `batch.size=16384`
   * `linger.ms=20`, `batch.size=262144`

```powershell
podman exec kafka-1 kafka-producer-perf-test --topic coffee-shop-orders-batching --num-records 6000 --record-size 1024 --throughput 300 --print-metrics --producer-props bootstrap.servers=$k acks=all linger.ms=0 batch.size=16384
```

3. Do each configuration **twice** and discard the first run (warm-up). From the last lines collect: avg latency, 50th and 99th percentile. From the metrics block collect `producer-metrics:batch-size-avg` and `producer-metrics:records-per-request-avg`. (Tip: pipe the output through `Select-String 'batch-size-avg|records-per-request-avg|records sent'`.)

**Questions A**
1. Which configuration has the lower median latency? By roughly how much, and which setting explains the difference?
2. What is `batch-size-avg` for each? The second configuration has `batch.size=262144` (256 KB). Why is the average batch nowhere near that?
3. Is the **99th** percentile reliably lower for `linger.ms=0`? Compare your two runs of the same configuration.

## Part B: reproduce reordering

Use a **one-partition** topic, so all records share one leader and one connection. Create `order-status` (1 partition, RF 3, `min.insync.replicas=2`) and a second topic `order-status-idempotent` with the same settings.

The tools are already written:
* [`OrderStatusProducer`](../java/src/main/java/training/module01/OrderStatusProducer.java) sends the four statuses of every order in lifecycle order, keyed by `orderId`. Arguments: topic, idempotence, number of orders, orders per second, max in flight.
* [`OrderStatusChecker`](../java/src/main/java/training/module01/OrderStatusChecker.java) reads the topic from the beginning and counts statuses that arrive out of lifecycle order, and duplicates.

Open **two** PowerShell windows. Compile once with `mvn -q compile dependency:build-classpath "-Dmdep.outputFile=cp.txt"` in the `java` folder, then in window 1:

```powershell
$cp = "target/classes;" + (Get-Content cp.txt)
java -cp $cp training.module01.OrderStatusProducer order-status false 30000 1500 5
```

While it runs (about 20 seconds), in window 2 find the **leader** of `order-status` and stop that broker:

```powershell
podman exec kafka-1 kafka-topics --bootstrap-server $k --describe --topic order-status
podman stop kafka-2        # use the broker that is the Leader (if it is kafka-1, use kafka-2 or kafka-3 for the commands)
```

When the producer finishes, start the broker again (`podman start kafka-2`, wait 20 seconds) and check:

```powershell
java -cp $cp training.module01.OrderStatusChecker order-status
```

**Reordering is a race, so you may need a second attempt.** If `outOfOrder=0` and `duplicates=0`, create a new topic and run it again, and stop the leader a little earlier.

Now repeat with `enable.idempotence=true`, on the other topic:

```powershell
java -cp $cp training.module01.OrderStatusProducer order-status-idempotent true 30000 1500 5
# stop the leader of order-status-idempotent while it runs, restart it afterwards
java -cp $cp training.module01.OrderStatusChecker order-status-idempotent
```

**Questions B**
1. How many `outOfOrder` and `duplicates` did you get without idempotence? With idempotence?
2. The checker prints examples like `order-15869 got CREATED after READY`. What happened to the batches to cause that?
3. The failing producer logged `retrying (2147483646 attempts left)`. Which setting is that, and what is its default?
4. The settings in both runs are `acks=all`, `max.in.flight.requests.per.connection=5`. What is the **only** difference, and what does it cost you?
5. What would setting `max.in.flight.requests.per.connection=1` have done without idempotence? Why is that a worse answer?

Solution: [`solutions/lab-03.md`](./solutions/lab-03.md).

## Check yourself
You can explain, with your own numbers, when a larger `linger.ms` helps and when it only adds latency, and you can reproduce and fix a reordering bug.

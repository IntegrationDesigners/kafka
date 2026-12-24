# Lab 02 (Levels 1-3): `acks` and `min.insync.replicas` under pressure

**Goal:** feel the difference between fire-and-forget (`acks=0`), leader ack (`acks=1`) and the ISR guarantee (`acks=all`), then see what a too-small ISR does to each.
**Needs:** the 3-broker environment running. **Rule:** stop only **one** broker at a time.

All commands run from PowerShell. `kafka-producer-perf-test` is a tool inside the broker container. Set `$k` once:

```powershell
$k = 'kafka-1:29092'
```

## Part A (Level 1): create the topic

```powershell
podman exec kafka-1 kafka-topics --bootstrap-server $k --create --topic coffee-shop-orders-durability --partitions 3 --replication-factor 3 --config min.insync.replicas=2
podman exec kafka-1 kafka-topics --bootstrap-server $k --describe --topic coffee-shop-orders-durability
```

Check that `Configs:` shows `min.insync.replicas=2`.

## Part B (Level 1): three runs, three guarantees

First a warm-up run (ignore the result), so the JVM is warm:

```powershell
podman exec kafka-1 kafka-producer-perf-test --topic coffee-shop-orders-durability --num-records 20000 --record-size 1024 --throughput -1 --producer-props bootstrap.servers=$k acks=1
```

Then the three measured runs, 50,000 records of 1 KB each. Run each one **twice** and look at the second result:

```powershell
foreach ($a in '0','1','all') {
  "=== acks=$a"
  podman exec kafka-1 kafka-producer-perf-test --topic coffee-shop-orders-durability --num-records 50000 --record-size 1024 --throughput -1 --producer-props bootstrap.servers=$k acks=$a | Select-Object -Last 1
}
```

Write down records/sec, avg latency and the 99th percentile for each.

**Expect:** the order `acks=0` > `acks=1` > `acks=all` in records/sec. The size of the gaps varies from run to run and from machine to machine, so do not compare absolute numbers with anyone else. `acks=0` does not wait for any reply, so its "latency" only measures how fast the producer hands data over.

## Part C (Level 2): shrink the ISR on purpose

1. Stop one broker and let the ISR shrink:

```powershell
podman stop kafka-3
Start-Sleep 15
podman exec kafka-1 kafka-topics --bootstrap-server $k --describe --topic coffee-shop-orders-durability
```

2. With `min.insync.replicas=2` the ISR (2 brokers) is still enough. Run `acks=all` again. Does it work?
3. Now demand more than the cluster can give:

```powershell
podman exec kafka-1 kafka-configs --bootstrap-server $k --alter --entity-type topics --entity-name coffee-shop-orders-durability --add-config min.insync.replicas=3
```

4. Run `acks=all` with a short timeout, so you do not wait two minutes:

```powershell
podman exec kafka-1 kafka-producer-perf-test --topic coffee-shop-orders-durability --num-records 2000 --record-size 1024 --throughput 500 --producer-props bootstrap.servers=$k acks=all delivery.timeout.ms=10000 request.timeout.ms=5000
```

5. Run it again with only 3 retries:

```powershell
podman exec kafka-1 kafka-producer-perf-test --topic coffee-shop-orders-durability --num-records 200 --record-size 1024 --throughput 100 --producer-props bootstrap.servers=$k acks=all retries=3 retry.backoff.ms=100
```

6. Run `acks=1` in the same state (`--num-records 2000 --throughput 500`).

## Part D: restore

```powershell
podman start kafka-3
podman exec kafka-1 kafka-configs --bootstrap-server $k --alter --entity-type topics --entity-name coffee-shop-orders-durability --add-config min.insync.replicas=2
Start-Sleep 20
podman exec kafka-1 kafka-topics --bootstrap-server $k --describe --topic coffee-shop-orders-durability
```

## Questions
1. In step 4 and step 5 the **final** error differs. What is it in each case, and why? Where do you still see `NOT_ENOUGH_REPLICAS` in step 4?
2. Does `acks=1` notice that the ISR is too small? What does that mean for your data?
3. `NotEnoughReplicasException` vs `NotEnoughReplicasAfterAppendException`: in which one can the record already be in the leader's log? What does that imply for retries without idempotence?
4. You are told "`acks=all` blocks when the ISR drops below `min.insync.replicas`". Is "blocks" accurate? What actually happens, and for how long?

Solution: [`solutions/lab-02.md`](./solutions/lab-02.md).

## Check yourself
You can explain, from the numbers and the error messages you saw, why `acks=all` plus `min.insync.replicas` is the only combination that turns an unsafe cluster state into a visible failure.

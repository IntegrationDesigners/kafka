# Lab 03 (Level 3): `max.poll.interval.ms`, rebalance loops and how to fix them

**Scenario:** a consumer calls an external service for each order. On a quiet day it works. When the service gets slow, the consumer group starts rebalancing over and over, the same orders are processed again and again, and the lag never goes down. Nobody changed the code.

**Goal:** reproduce the loop with a consumer whose processing is slower than `max.poll.interval.ms`, read the evidence, and fix it in three different ways. Then decide which fix suits which situation.
**Needs:** the 3-broker environment. **Rule:** this lab only runs client processes.

```powershell
$k = 'kafka-1:29092'
podman exec kafka-1 kafka-topics --bootstrap-server $k --create --topic slow-demo --partitions 1 --replication-factor 3 --config min.insync.replicas=2
podman exec kafka-1 bash -c "seq 1 20 | kafka-console-producer --bootstrap-server $k --topic slow-demo"
cd confluent/cert-training/java
mvn -q compile dependency:build-classpath "-Dmdep.outputFile=cp.txt"
$cp = "target/classes;" + (Get-Content cp.txt)
```

## Part A (Level 3): reproduce the loop

Open [`SlowConsumer.java`](../java/src/main/java/training/module01consumers/SlowConsumer.java). It reads `slow-demo` and "calls a slow service" by sleeping `processMs` per record, then commits with `commitSync()`. It prints the rebalance events and every commit result, and stops after 8 empty polls or 100 seconds.

Usage: `java -cp $cp training.module01consumers.SlowConsumer <group> <maxPollRecords> <processMs> <maxPollIntervalMs> <inline|offload>`

Run it with settings that cannot work: 10 records of 1.5 s each is 15 s per batch, and the interval is 10 s.

```powershell
java -cp $cp training.module01consumers.SlowConsumer slow-a 10 1500 10000 inline
```

Let it run for about a minute. The log is long: the lines starting with a time are the tool's own, the rest is the client's own warnings.

**Questions A**
1. What happens at the 10 s mark? Which log line tells you, and which thread logs it?
2. What does the consumer print when it tries to commit? Which exception is it, and what does `LOST` mean for the partition?
3. Look at the final line (`processed`, `distinct`). How many records were processed, how many different ones, and what does that say about progress?
4. The group has a single consumer here. Does the problem need two consumers to show up? What would a second consumer in the group add to it?
5. Which two settings does the warning suggest? Which one is the safer first step when you do not know why the processing is slow?

## Part B (Level 2): three fixes

Run each of these and compare with Part A:

```powershell
# 1. smaller batches: 5 x 1.5 s = 7.5 s < 10 s
java -cp $cp training.module01consumers.SlowConsumer slow-b 5 1500 10000 inline
# 2. bigger interval: 15 s < 20 s
java -cp $cp training.module01consumers.SlowConsumer slow-c 10 1500 20000 inline
# 3. process outside the polling thread (needs your code from Part C first)
java -cp $cp training.module01consumers.SlowConsumer slow-d 10 1500 10000 offload
```

Then try the "just shrink the batch" fix when **one record** is slow: `java -cp $cp training.module01consumers.SlowConsumer slow-e 1 12000 10000 inline` (stop it with Ctrl+C after about 40 s).

**Questions B**
1. Which fixes worked, and what is the rule that decides it? Write it as an inequality with `max.poll.records`, the time per record and `max.poll.interval.ms`.
2. Why did `max.poll.records=1` not help for `slow-e`? What would have been the right fix there?
3. What is the downside of a very large `max.poll.interval.ms`? (Think about what happens when a consumer is really stuck.)
4. What is the downside of a very small `max.poll.records`? (Think about commits and fetch efficiency.)

## Part C (Level 3): finish the offload mode

In `offload` mode the processing runs in another thread, but the starter simply waits and does not poll, so it fails like Part A. Finish `TODO 1` to `TODO 3`: pause the assigned partitions, call `poll()` in the waiting loop (it returns no records while paused, but it keeps the consumer alive in the group), and resume afterwards. Then run fix 3 from Part B.

**Questions C**
1. Why does `poll()` on a paused consumer keep the group membership alive? Which timer does it reset?
2. Why do you need `pause()` at all? What would happen to the records the extra `poll()` returns?
3. What is the risk of handing records to a worker thread and committing when it has finished? What if the worker thread crashes?
4. `session.timeout.ms` and `heartbeat.interval.ms` were not the problem in this lab. Why not? (Which thread sends heartbeats?)

Solution: [`solutions/lab-03.md`](./solutions/lab-03.md) and [`solutions/SlowConsumer.java`](./solutions/SlowConsumer.java).

## Clean up
```powershell
foreach ($g in 'slow-a','slow-b','slow-c','slow-d','slow-e') { podman exec kafka-1 kafka-consumer-groups --bootstrap-server $k --delete --group $g }
podman exec kafka-1 kafka-topics --bootstrap-server $k --delete --topic slow-demo
```

## Check yourself
You can tell a session timeout from a poll timeout from the log, and name three ways to fix the second one with their trade-offs.
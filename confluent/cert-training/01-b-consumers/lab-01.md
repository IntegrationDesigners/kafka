# Lab 01 (Level 2): consumer groups, assignment and static membership

**Scenario:** the `coffee-shop` order topic has 4 partitions and a fleet of consumers that scale up and down. During a deployment the whole fleet seems to "freeze" for a while. You will see exactly who owns which partition, what moves when a consumer joins or dies, and how `group.instance.id` and the assignor change that.

**Goal:** finish a small tool that prints assignment changes, then compare eager (`range`) and cooperative rebalancing, and dynamic and static membership.
**Needs:** the 3-broker environment. You need three terminal windows. **Rule:** this lab only stops client processes, never a broker.

```powershell
$k = 'kafka-1:29092'
podman exec kafka-1 kafka-topics --bootstrap-server $k --create --topic groups-demo --partitions 4 --replication-factor 3 --config min.insync.replicas=2
podman exec kafka-1 kafka-producer-perf-test --topic groups-demo --num-records 4000 --record-size 100 --throughput -1 --producer-props bootstrap.servers=$k
cd confluent/cert-training/java
mvn -q compile dependency:build-classpath "-Dmdep.outputFile=cp.txt"
$cp = "target/classes;" + (Get-Content cp.txt)
```

## Part A (Level 2): finish the tool

Open [`GroupMember.java`](../java/src/main/java/training/module01consumers/GroupMember.java). It joins a group and reads, but it prints nothing about assignments and ignores two of its arguments. Finish the three `TODO`s:

1. `partition.assignment.strategy` from the `assignor` argument.
2. `group.instance.id` when an instance id is given.
3. A `ConsumerRebalanceListener` that prints `REVOKED`, `ASSIGNED` and `LOST` with the partition numbers.

Recompile with `mvn -q compile`. Usage: `java -cp $cp training.module01consumers.GroupMember groups-demo <group> <range|roundrobin|sticky|cooperative> [instanceId|-]`.

## Part B (Level 2): who owns what? (eager, `range`)

1. Window 1: `java -cp $cp training.module01consumers.GroupMember groups-demo g-range range -`
2. Wait about 10 seconds, then window 2: the same command (same group).
3. Wait about 10 seconds, then window 3: the same command again.
4. In another window, look at the group: `podman exec kafka-1 kafka-consumer-groups --bootstrap-server $k --describe --group g-range`
5. Press **Ctrl+C** in window 2, and run the `--describe` command every 10 seconds for about 40 seconds. Note the time of each change in windows 1 and 3.

**Questions B**
1. Which partitions did the first consumer own alone, with two consumers, and with three? Is the split even?
2. When consumer 2 and 3 joined, what did consumer 1 print: only the partitions it lost, or all of its partitions? What does that tell you about the `range` assignor's rebalance protocol?
3. Start a fifth and a sixth consumer. How many of them get nothing, and what does that tell you about scaling a consumer group beyond the partition count?
4. After you pressed Ctrl+C in window 2, how long did its partitions stay with the dead consumer? Which setting decides that? (Hint: this tool never calls `close()`, so it never tells the group coordinator it is leaving.)

## Part C (Level 2): cooperative rebalancing

Repeat Part B steps 1 to 3 with a new group and `cooperative`: `java -cp $cp training.module01consumers.GroupMember groups-demo g-coop cooperative -`.

**Questions C**
1. What does consumer 1 print when consumer 2 joins now, compared to Part B?
2. `ASSIGNED []` appears several times. Is something wrong? What does `onPartitionsAssigned` receive with the cooperative protocol?
3. How many rebalance rounds did it take to hand a partition over? Why does the cooperative protocol need that?

## Part D (Level 3): static membership

Use a new group, `range`, and give each consumer an instance id:

1. Window 1: `... GroupMember groups-demo g-static range inst-a`
2. Window 2: `... GroupMember groups-demo g-static range inst-b`
3. When both have their partitions, press **Ctrl+C** in window 2, wait about 10 seconds, and start it again with **the same** `inst-b`.
4. Run `podman exec kafka-1 kafka-consumer-groups --bootstrap-server $k --describe --group g-static --members` and look at window 1.
5. Do it once more with a **different** id for the restart (`inst-b2`) and watch window 1 for about 40 seconds.

**Questions D**
1. Did window 1 print anything when `inst-b` restarted with the same id? Which partitions did the restarted consumer get?
2. When does a static member's restart cost a rebalance, and when does it not? Which setting limits how long its partitions wait when it does not come back?
3. When is static membership a good fit (think of a Kubernetes rolling update with a consumer that keeps local state), and what is the price?
4. A static member restarts with the **same** `group.instance.id` while its old process is still alive. What do you expect the old process to see? (Look in `theory.md`, or try it.)

Solution: [`solutions/lab-01.md`](./solutions/lab-01.md) and [`solutions/GroupMember.java`](./solutions/GroupMember.java).

## Check yourself
You can say, for a consumer that joins, leaves gracefully, crashes, or restarts as a static member, which partitions move, when, and which timeout triggers it.
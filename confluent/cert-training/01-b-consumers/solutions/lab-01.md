# Solution: Lab 01 (consumer groups, assignment and static membership)

The finished tool is [`GroupMember.java`](./GroupMember.java). The timings below are from a real run on the local 3-broker cluster, kafka-clients 3.6.1, `session.timeout.ms=30000`. The partition numbers and the reasons are stable; the exact seconds are not.

## Part B (eager, `range`)
Observed with 1, then 2, then 3 consumers (4 partitions):

| Moment | Consumer 1 | Consumer 2 | Consumer 3 |
|---|---|---|---|
| alone | `ASSIGNED [0,1,2,3]` | | |
| consumer 2 joins | `REVOKED [0,1,2,3]`, `ASSIGNED [0,1]` | `ASSIGNED [2,3]` | |
| consumer 3 joins | `REVOKED [0,1]`, `ASSIGNED [0,1]` | `REVOKED [2,3]`, `ASSIGNED [2]` | `ASSIGNED [3]` |

1. 4, then 2 and 2, then 2 and 1 and 1. With 4 partitions and 3 consumers the split can never be even: one consumer carries twice the load.
2. Consumer 1 printed **all** of its partitions as revoked, even partition 0 and 1 which it got straight back. That is the eager protocol: every member gives up everything, the group stops reading, and then the new assignment is handed out. It is "stop the world".
3. Consumers beyond the partition count sit idle (they join the group, own nothing, and only help as a standby). A topic with 4 partitions can never use more than 4 consumers in one group. Partition count is the ceiling on parallelism.
4. Consumer 2 was killed (Ctrl+C or `Stop-Process`, no `close()`), and for about **30 seconds** the `--describe` output still showed it as owner of its partitions. The coordinator only evicts a member whose heartbeats stop for `session.timeout.ms` (30 s here, 45 s by default). In a separate run, a consumer killed at 15:32:35 was removed at 15:33:06 (31 s) and its partitions were reassigned. During that time **nothing read** partitions 2 and 3, so lag on them grew. A graceful `consumer.close()` sends a leave-group request and the rebalance starts at once.

## Part C (cooperative)
Observed, three consumers joining one by one:

| Moment | Consumer 1 | Consumer 2 | Consumer 3 |
|---|---|---|---|
| consumer 2 joins | `REVOKED [2,3]`, `ASSIGNED []` | `ASSIGNED []`, then `ASSIGNED [2,3]` | |
| consumer 3 joins | (nothing for 0,1) | `REVOKED [3]`, `ASSIGNED []` | `ASSIGNED []`, then `ASSIGNED [3]` |

1. Consumer 1 only revoked the partitions that **move** (`[2,3]`). It kept reading 0 and 1 the whole time.
2. Nothing is wrong. With the cooperative protocol `onPartitionsAssigned` receives only the **newly added** partitions, not the full set. Use `consumer.assignment()` for the whole set (the "owns" line in the tool).
3. Two rounds: round one revokes what has to move, round two assigns it to the new owner. A partition may not have two owners at once, so the new owner must wait until the old owner has confirmed it let go. The price of not stopping everything is one extra rebalance round for the partitions that move. Use `CooperativeStickyAssignor` to get this behaviour (the default list since 3.0 is `[RangeAssignor, CooperativeStickyAssignor]`, which still starts with the eager range assignor; all members must agree on the protocol, so moving to cooperative takes a rolling restart with the cooperative assignor in the list first).

## Part D (static membership)
1. No. Consumer `inst-a` printed nothing when `inst-b` was killed and restarted 8 seconds later. The restarted consumer got `ASSIGNED [2,3]` immediately: the same partitions as before. `--describe --members` shows the `GROUP-INSTANCE-ID` column for both members.
2. It costs a rebalance when a **different** id joins (the `inst-b2` case) or when the member does not rejoin within `session.timeout.ms` (then it is evicted like any dead member). Observed for `inst-b2`: it joined 9 s after `inst-b` was killed, and consumer `inst-a` immediately printed `REVOKED [0,1]`. The new rebalance could not finish until the dead `inst-b` was evicted by its session timeout, so `inst-a` read **nothing** for about 18 s (`ASSIGNED` only came at the 30 s mark after the kill). Static membership only helps when the same id comes back. `session.timeout.ms` bounds how long a vanished static member holds its partitions.
3. Good for planned restarts with local state or an expensive warm-up (Kafka Streams state stores, caches), because the partitions return to the same member without a rebalance or a state rebuild. Price: you must set `session.timeout.ms` high enough for a restart, so a really dead instance is detected later, and its partitions are idle meanwhile.
4. The old process is **fenced**. Observed: the old process printed `LOST [0,1,2,3]`, logged "Caught fenced group.instance.id" and died with `FencedInstanceIdException`. The new process took over all partitions. It is the consumer counterpart of the producer's `ProducerFencedException` from Module 01-a Lab 05.

## Clean up
```powershell
foreach ($g in 'g-range','g-coop','g-static','g-dyn','g-fence') {
  podman exec kafka-1 kafka-consumer-groups --bootstrap-server kafka-1:29092 --delete --group $g
}
```
The delete only works when the group has no active members, so stop the consumers first (the group is empty after the session timeout).
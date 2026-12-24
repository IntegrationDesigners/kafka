# Solution: Lab 03

## Part A
```powershell
podman exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --create --topic orders-safe --partitions 1 --replication-factor 3 --config min.insync.replicas=2
podman exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --describe --topic orders-safe
```
`Isr` lists 3 brokers.

## Part B
`podman stop kafka-3`, then describe. Expected: `Isr` has 2 brokers (the stopped one is gone). If `kafka-3` was the leader, a new leader is elected from the ISR.

The `acks=all` produce **succeeds**: the ISR size (2) still meets `min.insync.replicas=2`.

## Part C
```powershell
podman exec kafka-1 kafka-configs --bootstrap-server kafka-1:29092 --alter --entity-type topics --entity-name orders-safe --add-config min.insync.replicas=3
```
* `acks=all`: fails. The producer logs `NOT_ENOUGH_REPLICAS` while it retries, and then reports `NotEnoughReplicasException: Messages are rejected since there are fewer in-sync replicas than required`. The ISR (2) is below the minimum (3).
* `acks=1`: succeeds. That is **not** good news. The record exists on only 2 of the 3 copies, and `min.insync.replicas` is ignored for `acks=1`. If the leader fails before the follower copies it, the record is lost.

## Part D
`podman start kafka-3`. After about 20 seconds the ISR is back to 3. Reading from the beginning shows `payment-1` and `payment-3` but not `payment-2`: it was rejected and never stored.

## Questions
* **`min.insync.replicas` combined with `acks=all`** makes an unsafe state fail loudly.
* RF=3, `min.insync.replicas=2`: **1** broker can fail. With `min.insync.replicas=3`: **0** (reads still work, writes with `acks=all` do not).
* Every node is both broker and KRaft controller. With one node down the controller quorum (2 of 3) still works. With two down, the cluster cannot elect leaders or shrink the ISR, so the lab would show timeouts instead of `NotEnoughReplicas`.

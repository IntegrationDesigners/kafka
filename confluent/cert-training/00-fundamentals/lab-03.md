# Lab 03 (Level 3, Problem): break a broker, protect your data

**Scenario:** `orders-safe` holds payments. Losing a payment is unacceptable, but the service must keep accepting orders when one broker is down. You must prove that the topic is configured for this, and then find out what happens when it is not.

**Rules:** stop **one** broker at a time. Use `kafka-1` for all commands, and stop `kafka-3`.

## Part A: build it

1. Create `orders-safe` with 1 partition, replication factor 3, and `min.insync.replicas=2`. (Look up the right option for `kafka-topics --config`.)
2. Describe it and note the leader and ISR.

## Part B: lose a broker

3. Stop `kafka-3`: `podman stop kafka-3`. Wait 15 seconds.
4. Describe the topic again. What happened to the ISR? Did the leader change?
5. Produce a record with `acks=all`:

```powershell
"payment-1" | podman exec -i kafka-1 kafka-console-producer --bootstrap-server kafka-1:29092 --topic orders-safe --producer-property acks=all --producer-property delivery.timeout.ms=10000 --producer-property request.timeout.ms=5000
```

**Does it succeed? Why?**

## Part C: make it fail on purpose

6. Raise `min.insync.replicas` to 3 on the existing topic (`kafka-configs --alter ... --add-config`).
7. Produce `payment-2` again with `acks=all`. What error do you get and why?
8. Produce `payment-3` with `acks=1`. Does it succeed? Is that good news?

## Part D: recover

9. Start the broker again: `podman start kafka-3`. Wait 20 seconds and describe the topic.
10. Read the topic from the beginning. Which payments are there?

## Questions
* Which setting turns a "silent risk" into a visible error?
* With RF=3, `min.insync.replicas=2` and `acks=all`, how many brokers can fail while writes still work? And with `min.insync.replicas=3`?
* Why did we stop only one broker?

## Check yourself
You can state, for any combination of RF, `min.insync.replicas` and `acks`, whether a write is accepted and whether it can be lost.

Solution: [`solutions/lab-03.md`](./solutions/lab-03.md).

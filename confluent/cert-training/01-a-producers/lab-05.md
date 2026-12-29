# Lab 05 (Levels 2-3): transactions, atomic writes and `read_committed`

**Scenario:** when a customer pays, the order service writes `CREATED` to `orders-tx` **and** `PAID` to `payments-tx`. If it crashes between the two writes, you get an order without a payment, or the other way round. A transaction makes both writes succeed together or not at all.

**Goal:** write a transactional producer, then see what committed, aborted and open transactions look like to a consumer, and what happens when two producers share a `transactional.id`.
**Needs:** the 3-broker environment, and Lab 01. **Rule:** stop only **one** broker at a time (the transaction log itself is replicated over 3 brokers).

```powershell
$k = 'kafka-1:29092'
foreach ($t in 'orders-tx','payments-tx') {
  podman exec kafka-1 kafka-topics --bootstrap-server $k --create --topic $t --partitions 1 --replication-factor 3 --config min.insync.replicas=2
}
cd confluent/cert-training/java
mvn -q compile dependency:build-classpath "-Dmdep.outputFile=cp.txt"
$cp = "target/classes;" + (Get-Content cp.txt)
```

## Part A (Level 2): finish the producer

Open [`TransactionalOrderProducer.java`](../java/src/main/java/training/module01/TransactionalOrderProducer.java). It sends one order and one payment, and has three modes: `commit`, `abort` (the payment service failed after the order was sent) and `hold` (sleep 30 s with the transaction open).

1. **Run the unfinished starter first**, in `abort` mode: `java -cp $cp training.module01.TransactionalOrderProducer order-service-1 abort`. It says nothing was aborted. Read the topic and note that both records are there: without a transaction, "abort" means nothing.
2. Finish the four `TODO`s: `transactional.id`, `initTransactions()`, `beginTransaction()`, and commit or abort at the end. Use a `catch` that closes the producer for the fatal exceptions and aborts for the others. (Look up which ones are fatal in the `KafkaProducer` Javadoc.)
3. Recompile (`mvn -q compile`) and run it in `commit` mode, then in `abort` mode:

```powershell
java -cp $cp training.module01.TransactionalOrderProducer order-service-1 commit
java -cp $cp training.module01.TransactionalOrderProducer order-service-1 abort
```

## Part B (Level 1): what does a consumer see?

Read `orders-tx` twice, once for each isolation level:

```powershell
foreach ($iso in 'read_uncommitted','read_committed') {
  "=== $iso"
  podman exec kafka-1 kafka-console-consumer --bootstrap-server $k --topic orders-tx --from-beginning --timeout-ms 8000 --isolation-level $iso --property print.offset=true --property print.key=true
}
podman exec kafka-1 kafka-run-class kafka.tools.GetOffsetShell --bootstrap-server $k --topic orders-tx
```

The `TimeoutException` at the end is expected (`--timeout-ms`).

**Questions B**
1. Which records does each isolation level show? Which is the default for a consumer?
2. Look at the offsets and at the end offset from `GetOffsetShell`. Some offsets are missing from both listings. What occupies them?
3. Do `payments-tx` and `orders-tx` agree about which orders exist for a `read_committed` consumer?

## Part C (Level 3): an open transaction blocks readers

1. In window 1, start a producer that holds its transaction open:
   `java -cp $cp training.module01.TransactionalOrderProducer svc-A hold`
2. Within 30 seconds, in window 2, commit a different order with a **different** `transactional.id`:
   `java -cp $cp training.module01.TransactionalOrderProducer svc-B commit`
3. Still within the 30 seconds, read `orders-tx` with `read_committed`, then with `read_uncommitted` (as in Part B).
4. Wait for `svc-A` to finish and read with `read_committed` again.

**Questions C**
1. Did `svc-B`'s committed order show up for the `read_committed` reader while `svc-A` was open? Why or why not?
2. What is the name of the offset up to which a `read_committed` consumer may read?
3. What does this mean for a consumer if a producer crashes with a transaction open? Which setting makes the broker abort it eventually, and what is its default?

## Part D (Level 3): zombie producers and fencing

1. Start `java -cp $cp training.module01.TransactionalOrderProducer svc-F hold`.
2. Within 30 seconds start a second instance with the **same** id: `... svc-F commit`.
3. Watch the first instance's output, then read `orders-tx` with both isolation levels.

**Questions D**
1. What happens to the first instance, and what is the exception called?
2. What happened to the first instance's records (the ones it sent before the second instance started)?
3. Why does Kafka do this? Which real-world situation is it protecting you from?
4. Should every instance of a service use the same `transactional.id`, or a different one? Why?

## Part E: predict, then try

Predict what happens when you add `acks=1` to a transactional producer. Then run it:

```powershell
java -cp $cp training.module01.TransactionalOrderProducer svc-X commit orders-tx payments-tx 1
```

Solution: [`solutions/lab-05.md`](./solutions/lab-05.md) and [`solutions/TransactionalOrderProducer.java`](./solutions/TransactionalOrderProducer.java).

## Check yourself
You can explain, for a transaction that is committed, aborted, still open and fenced, what a `read_uncommitted` and a `read_committed` consumer see, and why a stable `transactional.id` matters.

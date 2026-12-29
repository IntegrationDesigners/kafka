# Lab 04 (Level 2): poison pills, dead letter queues and `read_committed` lag

**Scenario:** the payments topic receives JSON from many teams. Last Friday one team deployed a bug and sent a few records in the wrong format. The payment consumer stopped, the lag climbed, and every valid payment behind the bad one waited until Monday. Separately, the operations team asks why a `read_committed` group shows lag when the consumer is "not slow".

**Goal:** reproduce a poison pill, handle it by skipping and by a dead letter queue (DLQ), and see why an open transaction shows up as lag.
**Needs:** the 3-broker environment, and the finished `TransactionalOrderProducer` from [Module 01-a Lab 05](../01-a-producers/lab-05.md) for Part C. **Rule:** this lab only runs client processes.

```powershell
$k = 'kafka-1:29092'
foreach ($t in 'payments-json','payments-dlq') {
  podman exec kafka-1 kafka-topics --bootstrap-server $k --create --topic $t --partitions 1 --replication-factor 3 --config min.insync.replicas=2
}
cd confluent/cert-training/java
mvn -q compile dependency:build-classpath "-Dmdep.outputFile=cp.txt"
$cp = "target/classes;" + (Get-Content cp.txt)
java -cp $cp training.module01consumers.PaymentProducer
```

`PaymentProducer` sends 10 payments with keys `p-1` to `p-10`. Payments 3, 6 and 9 are not valid JSON (offsets 2, 5 and 8).

## Part A (Level 1): the poison pill

Open [`PaymentProcessor.java`](../java/src/main/java/training/module01consumers/PaymentProcessor.java). Its `StrictDeserializer` throws when a value is not a payment, standing in for a real JSON or Avro deserializer. Run it in `strict` mode, which does nothing special about failures:

```powershell
java -cp $cp training.module01consumers.PaymentProcessor pay-strict strict
podman exec kafka-1 kafka-consumer-groups --bootstrap-server $k --describe --group pay-strict
```

**Questions A**
1. Which offset does `poll()` fail at, and what happens when the tool polls again?
2. What is the committed offset and the lag of `pay-strict`? Which payments are blocked, and are they valid?
3. Which exception is it, and what two pieces of information does it give you that you need for a fix?
4. If you start more consumers in the same group, does one of them get past the bad record? Why or why not?

## Part B (Level 2): skip, or dead-letter

Finish the two `TODO`s in `PaymentProcessor.java`:
1. `skip` mode: in the `catch` block, step over the bad record and keep going.
2. `dlq` mode: this mode reads plain strings (so `poll()` never fails) and validates in the application. Send invalid records to `payments-dlq` with headers `x-original-topic`, `x-original-partition`, `x-original-offset` and `x-error`, and wait for the broker to confirm **before** the offsets are committed.

Run both, using new groups, and look at the DLQ:
```powershell
java -cp $cp training.module01consumers.PaymentProcessor pay-skip skip
java -cp $cp training.module01consumers.PaymentProcessor pay-dlq dlq
podman exec kafka-1 kafka-console-consumer --bootstrap-server $k --topic payments-dlq --from-beginning --timeout-ms 5000 --property print.headers=true --property print.key=true
```

**Questions B**
1. How many payments did each mode process correctly, and how many bad ones did it see?
2. After `skip`, can anyone find out which records were bad and what was in them? What did `dlq` keep?
3. Why must the DLQ `send` be confirmed before `commitSync()`? What happens to a bad record if the order is reversed and the consumer crashes in between?
4. What would a real DLQ consumer do with the headers? Why is `x-original-offset` useful?
5. A record fails not because it is malformed but because a downstream service is down for 10 minutes. Is the DLQ the right answer? What would you do instead?

## Part C (Level 3): an open transaction looks like lag

You need the topics `orders-tx` and `payments-tx` (1 partition each) from Module 01-a Lab 05; create them as in that lab if they are gone. The producer must be your **finished** version.

```powershell
java -cp $cp training.module01.TransactionalOrderProducer svc-1 commit
java -cp $cp training.module01.TransactionalOrderProducer svc-1 abort
java -cp $cp training.module01.TransactionalOrderProducer svc-1 commit
podman exec kafka-1 kafka-console-consumer --bootstrap-server $k --topic orders-tx --group g-iso --from-beginning --timeout-ms 6000 --isolation-level read_committed
podman exec kafka-1 kafka-consumer-groups --bootstrap-server $k --describe --group g-iso
```

1. Note `CURRENT-OFFSET`, `LOG-END-OFFSET` and `LAG`.
2. In window 1, hold a transaction open: `java -cp $cp training.module01.TransactionalOrderProducer svc-2 hold`.
3. In window 2, within 30 seconds: commit another one with `svc-3 commit`, read with the same group (without `--from-beginning`) and describe it again:
   ```powershell
   java -cp $cp training.module01.TransactionalOrderProducer svc-3 commit
   podman exec kafka-1 kafka-console-consumer --bootstrap-server $k --topic orders-tx --group g-iso --timeout-ms 5000 --isolation-level read_committed
   podman exec kafka-1 kafka-consumer-groups --bootstrap-server $k --describe --group g-iso
   ```
4. After `svc-2` is done, repeat the read and the `--describe`.

**Questions C**
1. After the first read, why do `CURRENT-OFFSET` and `LOG-END-OFFSET` match even though three records plus an aborted one were written? What occupies the extra offsets?
2. While `svc-2` was open: how many messages did the `read_committed` consumer receive, and what lag did the CLI show? Is the consumer slow?
3. Which offset is the consumer stuck behind? How do you tell "stuck behind an open transaction" from "slow consumer"? (Look at the number of records fetched and at which producer is open.)
4. What did the group do once `svc-2` finished?
5. What two settings on the **producer** and **broker** limit how long a transaction can stay open?

Solution: [`solutions/lab-04.md`](./solutions/lab-04.md) and [`solutions/PaymentProcessor.java`](./solutions/PaymentProcessor.java).

## Clean up
```powershell
foreach ($g in 'pay-strict','pay-skip','pay-dlq','g-iso') { podman exec kafka-1 kafka-consumer-groups --bootstrap-server $k --delete --group $g }
foreach ($t in 'payments-json','payments-dlq') { podman exec kafka-1 kafka-topics --bootstrap-server $k --delete --topic $t }
```

## Check yourself
You can explain why one bad record stops a partition, name two ways out with their cost, and say why `read_committed` lag can rise while the consumer is perfectly healthy.
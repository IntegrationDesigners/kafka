# Lab 01 (Level 2): produce and consume Avro, and read the wire format

**Goal:** send `Order` records through the Schema Registry serializer, see what lands in the registry and what lands in the topic, and decode the bytes yourself.
**Needs:** the environment from [`environment/setup.md`](../environment/setup.md) with `schema-registry` Up. **Rule:** this lab only runs client processes (the one optional step that stops the registry is marked).

```powershell
$k = 'kafka-1:29092'
$sr = 'http://localhost:8081'
podman exec kafka-1 kafka-topics --bootstrap-server $k --create --topic orders-avro --partitions 3 --replication-factor 3 --config min.insync.replicas=2
cd confluent/cert-training/java
mvn -q compile dependency:build-classpath "-Dmdep.outputFile=cp.txt"
$cp = "target/classes;" + (Get-Content cp.txt)
Invoke-RestMethod "$sr/subjects"     # an empty list: nothing registered yet
```

The schema is [`order-v1.avsc`](../java/src/main/resources/avro/order-v1.avsc): `orderId` (string), `customer` (string), `amount` (double), in the namespace `training`.

## Part A (Level 2): the producer

Open [`AvroOrderProducer.java`](../java/src/main/java/training/module02/AvroOrderProducer.java) and finish `TODO 1` to `TODO 3`. Usage: `AvroOrderProducer [topic] [schemaName] [count] [topic|record|topicrecord] [autoRegister]`.

```powershell
java -cp $cp training.module02.AvroOrderProducer orders-avro order-v1 5
Invoke-RestMethod "$sr/subjects"
Invoke-RestMethod "$sr/subjects/orders-avro-value/versions"
Invoke-RestMethod "$sr/subjects/orders-avro-value/versions/latest"
```

Now run the producer **a second time** and list the versions again. Then try a topic with no registered schema, and with auto-registration switched off:

```powershell
java -cp $cp training.module02.AvroOrderProducer orders-avro-new order-v1 1 topic false
```

(The broker may create the topic `orders-avro-new` on the way. You delete it in the clean-up.)

**Questions A**
1. Which subject was created, and why is there no `orders-avro-key`?
2. After the second run, how many versions does the subject have, and is the schema ID the same? Why?
3. What is the difference between a schema **version** and a schema **ID**? Which one travels in every message?
4. What did the last command print? At which point did it fail, and did anything reach the topic?
5. Why would a production application run with `auto.register.schemas=false`?

## Part B (Level 2): the consumer

Finish `TODO 1` and `TODO 2` in [`AvroOrderConsumer.java`](../java/src/main/java/training/module02/AvroOrderConsumer.java), then run it:

```powershell
java -cp $cp training.module02.AvroOrderConsumer orders-avro-reader orders-avro
```

**Optional (stops the registry, not a broker):** with the registry stopped, run the producer and then a fresh consumer group, then start it again.
```powershell
podman stop schema-registry
java -cp $cp training.module02.AvroOrderProducer orders-avro order-v1 1
java -cp $cp training.module02.AvroOrderConsumer orders-avro-reader-2 orders-avro
podman start schema-registry      # wait about 15 seconds
```

**Questions B**
1. Which two things must the consumer be told in order to read the records? Where does it get the schema from?
2. The record is a `GenericRecord`. Which schema does it carry, and which setting would give you a generated class instead?
3. How often do you think the consumer calls the registry during the run? What would change if the registry were stopped halfway through?
4. (Optional step) What happened to the producer, and to the new consumer, while the registry was down? Why?

## Part C (Level 2): the bytes

Finish the `TODO` in [`WireFormatDump.java`](../java/src/main/java/training/module02/WireFormatDump.java). It reads the value as raw bytes, with no registry involved.

```powershell
java -cp $cp training.module02.WireFormatDump orders-avro 5
Invoke-RestMethod "$sr/schemas/ids/<the schemaId it printed>"
```

For comparison, the decoder that ships with Confluent Platform, run inside the registry container:

```powershell
podman exec schema-registry kafka-avro-console-consumer --bootstrap-server kafka-1:29092 --topic orders-avro --from-beginning --max-messages 3 --property schema.registry.url=http://schema-registry:8081
```

**Questions C**
1. What are the first byte and the next four bytes? Does the schema ID you decoded match the ID of `orders-avro-value`?
2. How long is the payload for one record? Think about what it contains and what it does **not** contain. Compare with the same order as JSON.
3. Why is the schema ID in **every** message and not only in the first one?
4. What would a consumer with a plain `StringDeserializer` print?

## Part D (Level 2): subject naming strategies

The same schema, three naming strategies, one topic each:

```powershell
java -cp $cp training.module02.AvroOrderProducer orders-topic order-v1 2 topic
java -cp $cp training.module02.AvroOrderProducer orders-record order-v1 2 record
java -cp $cp training.module02.AvroOrderProducer orders-trecord order-v1 2 topicrecord
Invoke-RestMethod "$sr/subjects"
```

**Questions D**
1. Which subjects exist now? Which strategy gave which?
2. You want `OrderPlaced`, `OrderPaid` and `OrderShipped` events in **one** topic, each with its own evolving schema. Which strategy fits, and why does `TopicNameStrategy` not?
3. You write the same `training.Order` record to two topics with `RecordNameStrategy`. How many subjects and how many schema IDs is that? What follows for evolving the schema?

Solution: [`solutions/lab-01.md`](./solutions/lab-01.md), with the finished tools [`AvroOrderProducer.java`](./solutions/AvroOrderProducer.java), [`AvroOrderConsumer.java`](./solutions/AvroOrderConsumer.java) and [`WireFormatDump.java`](./solutions/WireFormatDump.java).

## Clean up
Deleting a subject is a soft delete, so delete it a second time with `?permanent=true`.
```powershell
foreach ($s in 'orders-avro-value','orders-topic-value','training.Order','orders-trecord-training.Order') {
    Invoke-RestMethod -Method Delete "$sr/subjects/$s" | Out-Null
    Invoke-RestMethod -Method Delete "$sr/subjects/${s}?permanent=true" | Out-Null
}
foreach ($t in 'orders-avro','orders-avro-new','orders-topic','orders-record','orders-trecord') { podman exec kafka-1 kafka-topics --bootstrap-server $k --delete --topic $t }
foreach ($g in 'orders-avro-reader','orders-avro-reader-2') { podman exec kafka-1 kafka-consumer-groups --bootstrap-server $k --delete --group $g }
```
Errors for subjects or topics that do not exist are fine. Keep `orders-avro` and `orders-avro-value` if you go straight on to Lab 02.

## Check yourself
You can say what is in the first 5 bytes of a record, what is in the registry and what is in the topic, and which subject a given naming strategy produces.

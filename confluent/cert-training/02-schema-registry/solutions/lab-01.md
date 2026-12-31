# Solution: Lab 01 (produce and consume Avro, the wire format)

The finished tools are [`AvroOrderProducer.java`](./AvroOrderProducer.java), [`AvroOrderConsumer.java`](./AvroOrderConsumer.java) and [`WireFormatDump.java`](./WireFormatDump.java). Copy them over the starters in `java/src/main/java/training/module02/` to run them.

> The module was written **without** a running Schema Registry (the container host was not available). The answers come from the documented behaviour of `kafka-avro-serializer` 7.6.0 and the registry REST API. The values (IDs, offsets, partitions) are examples. If your output differs in anything but those, tell the course owner.

## Part A
After the first run, `GET /subjects` returns `["orders-avro-value"]`, its `versions` are `[1]`, and `versions/latest` shows `id`, `version`, the `subject` and the schema as a string. In a fresh registry the ID is `1`.

1. `orders-avro-value`. With the default `TopicNameStrategy` the value schema is registered as `<topic>-value`. There is no `-key` subject because the key is serialised with `StringSerializer`, which has no schema. A key subject exists only when the key serializer is an Avro one.
2. One version, and the same ID. The registry recognises a schema that is already registered in the subject and returns its existing ID instead of creating a new version. (The serializer would not even ask again within one run: it caches `schema -> ID`.)
3. The **version** is a counter inside one subject (1, 2, 3) used by humans, by `versions/latest` and by the compatibility check. The **ID** is global in the registry, identifies one unique schema text, and is what goes into **every message**. The same schema registered under two subjects has two versions (one in each) and **one** ID.
4. The producer prints `REJECTED by the serializer: ...` with the registry's `Subject 'orders-avro-new-value' not found` (error code `40401`). With `auto.register.schemas=false` the serializer only looks the schema up. It does not register it, so a subject that nobody registered gives an error. The failure is in `send()`, in the serializer, **before** the record is handed to the broker, so nothing was written (the topic itself may have been created by then, when the producer asked for its metadata).
5. So that an application cannot change a contract by accident. Schemas are registered by a deliberate step (a CI job, the REST API), reviewed, and checked for compatibility there. At run time the application can only use schemas that exist. It also avoids giving the application permission to write to the registry.

## Part B
The consumer prints one line per record, for example:
```text
p1 @0 fields=[orderId, customer, amount] {"orderId": "o-1", "customer": "customer-1", "amount": 10.0}
done: 5 records
```

1. The **bootstrap servers** and the **registry URL** (`schema.registry.url`). The schema is **not** in the message: the message holds the schema ID, and the deserializer fetches the schema from the registry with `GET /schemas/ids/{id}`.
2. The **writer's** schema, the one that was registered under the ID in the message. A generated class (`SpecificRecord`) needs the setting `specific.avro.reader=true` and the generated class on the classpath. Then the data is resolved against **your** class's schema.
3. Once per distinct schema ID, not once per record. The result is cached in the deserializer. If the registry stopped halfway, records with an **already seen** ID would still be read. A record with a **new** ID would fail.
4. The producer: nothing was cached for it yet in a new JVM, so the lookup of the schema ID fails and `send()` throws a `SerializationException` (typically a connection error) before anything is sent. The new consumer group: it starts with an empty cache, so the first record fails with a `SerializationException` ("Error retrieving Avro schema ..."). A consumer that was **already running** and had cached the ID would have continued. This is also why you monitor the registry: a down registry stops new producers and new consumers, not the ones that are warm.

## Part C
```text
p1 @0 key=o-1 total=33 bytes magic=0 schemaId=1 payload=28 bytes
   first bytes: 00 00 00 00 01 06 6f 2d 31 ...
```
(The key, the total and the partition differ in your run. The payload length depends on the strings you produced.)

1. The first byte is the **magic byte**, `0`. The next four bytes are the **schema ID**, a big-endian int (`00 00 00 01` is 1). It matches the `id` of `GET /subjects/orders-avro-value/versions/latest`, and `GET /schemas/ids/<id>` returns the schema text.
2. 23 bytes in the example: `o-1` is 1 length byte + 3 bytes, `customer-1` is 1 + 10, the double is 8. The Avro payload is the field values in order: a string is its length (zig-zag varint) followed by its UTF-8 bytes, a double is 8 bytes. It contains **no field names and no type information**. The same order as JSON repeats `"orderId"`, `"customer"` and `"amount"` in every record, so the Avro value is much smaller.
3. A topic can hold records written with different schemas (after an upgrade, or from different producers), and a consumer can start at any offset. Each record has to say which writer schema decodes it. The 4 bytes are a small price to pay for it.
4. Mostly noise: the magic byte and the ID bytes are not printable, and the Avro payload is partly readable (the strings) and partly binary (lengths and the double). It is the same as what a plain console consumer shows. `kafka-avro-console-consumer` decodes it back to JSON.

## Part D
```text
["orders-avro-value","orders-topic-value","training.Order","orders-trecord-training.Order"]
```
1. `topic` gives `orders-topic-value` (also `orders-avro-value` from Part A). `record` gives `training.Order`, the full name of the record: namespace + name. `topicrecord` gives `orders-trecord-training.Order`.
2. `RecordNameStrategy` (or `TopicRecordNameStrategy` if each topic should evolve alone). Each event type has its own subject, so each has its own versions and its own compatibility check. With `TopicNameStrategy` there is **one** subject for the topic (`<topic>-value`), so all three types would have to be versions of the **same** schema, and the compatibility check would compare an `OrderPlaced` with an `OrderPaid`.
3. One subject (`training.Order`) and one schema ID, because the schema text is the same. The subject is shared across the topics, so the schema evolves **once for all of them**: a change that is right for one topic is applied to the other too. `TopicRecordNameStrategy` avoids this.

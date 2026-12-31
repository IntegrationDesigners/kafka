# Theory: Schema Registry

Only what the exam and the labs need. The behaviour of the serializers is that of Confluent Platform / `kafka-avro-serializer` **7.6.0**, the version the labs use. Avro only: the exam also mentions Protobuf and JSON Schema, which follow the same registry model.

## 1. Why schemas

* Kafka stores **bytes**. Producers and consumers must agree on what the bytes mean. Without a contract, a producer that renames a field breaks every consumer, and the failure shows up in the consumer, later.
* A **schema** is that contract: field names, types, defaults. Avro binary data does **not** contain field names, so it is also much smaller than JSON.
* The **Schema Registry** is a separate service (not part of the brokers) that stores the schemas, gives each one an **ID**, and checks that every new version is **compatible** with the earlier ones, so producers and consumers can be upgraded independently.
* The brokers know nothing about schemas. A producer that writes plain bytes to the topic is accepted. Enforcement happens in the **serializer** (registers or looks up the schema) and in the **registry** (rejects an incompatible version). (Confluent Server can validate IDs on the broker, but that is not Apache Kafka behaviour.)

## 2. Avro basics

| Concept | What to remember |
|---|---|
| `record` | Named type with an ordered list of fields. `name` + `namespace` give the full name (for example `training.Order`) |
| Primitives | `null`, `boolean`, `int`, `long`, `float`, `double`, `bytes`, `string` |
| Complex types | `record`, `enum`, `array`, `map`, `union`, `fixed` |
| `default` | The value used when a field is **missing in the data being read**. It is what makes a field "optional" for evolution |
| Optional field | A union with `null` first and `"default": null`: `{"name":"notes","type":["null","string"],"default":null}`. The default must match the **first** type of the union |
| Logical types | A `long` with `"logicalType":"timestamp-millis"`, a `bytes` with `decimal`, an `int` with `date` |
| Type promotion | The reader may read: `int` as `long`, `float`, `double`; `long` as `float`, `double`; `float` as `double`; `string` as `bytes` and the reverse. **Never the other way round** |
| Writer vs reader schema | The data is always decoded with the **writer's** schema (the one it was written with), then resolved to the **reader's** schema (the one your code uses). Evolution rules are rules about this resolution |

Two consequences:

* Avro binary encodes the fields **in order**, with no names. Reading is only possible with the writer's schema. That is why the schema ID travels with each message.
* **Reordering** fields is compatible, because resolution matches fields by **name**.

## 3. How the registry works

* **Subject:** the name under which a series of schema **versions** is stored. Versions are numbered 1, 2, 3 within a subject. Compatibility is checked **within a subject**.
* **Schema ID:** a number the registry gives to a unique schema. It is **global** (across subjects) and never reused. If the same schema is registered under two subjects, it has the **same ID** but a version in each. Registering an identical schema again returns the existing ID and creates no new version.
* **Storage:** the registry keeps its data in a compacted, single-partition Kafka topic, `_schemas`. The registry process itself is stateless apart from a cache. One instance is the primary and does the writes. Delete the topic and all schemas are gone.
* **Delete:** `DELETE /subjects/{subject}` is a **soft** delete. Add `?permanent=true` as a second step for a **hard** delete.

### REST API
| Call | Purpose |
|---|---|
| `GET /subjects` | list subjects |
| `GET /subjects/{s}/versions` | list version numbers |
| `GET /subjects/{s}/versions/latest` | schema, version and ID |
| `GET /schemas/ids/{id}` | the schema for an ID |
| `POST /subjects/{s}/versions` | register a schema (checks compatibility first) |
| `POST /compatibility/subjects/{s}/versions/latest` | **test** a schema without registering it |
| `GET /config`, `PUT /config` | global compatibility level |
| `GET /config/{s}`, `PUT /config/{s}`, `DELETE /config/{s}` | per-subject level (`?defaultToGlobal=true` on GET shows the effective one) |

Registry error codes you should recognise: HTTP **409** (incompatible schema), **404** with error code `40401` (subject not found), `40402` (version not found), `40403` (schema not found), **422** with `42201` (invalid schema).

### Subject naming strategies
| Strategy | Subject | Use it when |
|---|---|---|
| `TopicNameStrategy` (**default**) | `<topic>-value`, `<topic>-key` | one schema type per topic. The registry then enforces that the topic holds one evolving type |
| `RecordNameStrategy` | the full record name, `training.Order` | **several event types in one topic**, with the type's schema evolving on its own. Same type in several topics shares a subject |
| `TopicRecordNameStrategy` | `<topic>-<full record name>` | several types in a topic **and** independent evolution per topic |

Set it with `value.subject.name.strategy` (and `key.subject.name.strategy` for keys). Keys and values have **separate** subjects, and a key only has one if it is serialised with Avro.

#### Examples

Take two topics, `orders` and `orders-eu`. Events of two record types are written to them: `com.shop.OrderPlaced` and `com.shop.OrderPaid` (the full name is namespace + name).

**Which subjects does each strategy create?**

| Written | `TopicNameStrategy` | `RecordNameStrategy` | `TopicRecordNameStrategy` |
|---|---|---|---|
| `OrderPlaced` to `orders` | `orders-value` | `com.shop.OrderPlaced` | `orders-com.shop.OrderPlaced` |
| `OrderPaid` to `orders` | `orders-value` (**same subject**) | `com.shop.OrderPaid` | `orders-com.shop.OrderPaid` |
| `OrderPlaced` to `orders-eu` | `orders-eu-value` | `com.shop.OrderPlaced` (**same subject** as in `orders`) | `orders-eu-com.shop.OrderPlaced` |

**What that means in practice**

* **`TopicNameStrategy`:** `OrderPlaced` and `OrderPaid` both go to `orders-value`, so they are two **versions of one subject**. Version 1 is the `OrderPlaced` schema, and registering `OrderPaid` as version 2 is a compatibility check of an `OrderPaid` against an `OrderPlaced`. It is rejected unless the two happen to be compatible. This is why the strategy fits **one type per topic**, and why it is the right choice when you want the registry to guarantee that a topic holds one kind of record.
* **`RecordNameStrategy`:** `com.shop.OrderPlaced` and `com.shop.OrderPaid` are two subjects, each with its own versions and its own compatibility check. Both types can live in one topic. The price: `OrderPlaced` is **one subject for every topic**. Evolve it for `orders` and `orders-eu` sees the same change, and the registry no longer limits which types may appear in a topic.
* **`TopicRecordNameStrategy`:** like the previous one, but per topic. `orders-com.shop.OrderPlaced` and `orders-eu-com.shop.OrderPlaced` evolve **separately**. It gives the most isolation and the most subjects.

**Choosing**

| Situation | Strategy |
|---|---|
| One event type per topic (the usual case, and the default of the serializers) | `TopicNameStrategy` |
| Event sourcing: the history of one entity (`OrderPlaced`, `OrderPaid`, `OrderShipped`) in **one** topic, in order, so a consumer sees them in order | `RecordNameStrategy` |
| The same as above, but `orders` and `orders-eu` must be allowed to evolve their types at different speeds | `TopicRecordNameStrategy` |

**How to set it**

```java
// producer: the value serializer picks the subject
props.put("value.serializer", KafkaAvroSerializer.class.getName());
props.put("value.subject.name.strategy", RecordNameStrategy.class.getName());
// io.confluent.kafka.serializers.subject.RecordNameStrategy
// io.confluent.kafka.serializers.subject.TopicRecordNameStrategy
```

* The strategy is chosen **by the producer**. The consumer does not need it to read, because the schema ID in the message is enough.
* The key has its own setting, `key.subject.name.strategy`. A String key has no subject, as the table above only shows value subjects.
* `RecordNameStrategy` and `TopicRecordNameStrategy` need a **record** type, so they do not work with a bare `string` or `int` schema.
* Switching an existing topic to another strategy creates **new subjects** and starts their history at version 1. The old subject stays, with no new versions, so decide the strategy before the topic has data.

## 4. Compatibility modes

Think of two parties: the **writer** (producer) and the **reader** (consumer). The registry compares the **new** schema with the **previous** one(s):

| Mode | Checks the new schema against | The guarantee | Upgrade first |
|---|---|---|---|
| `BACKWARD` (**default**) | the **latest** version | Consumers on the **new** schema can read data written with the **previous** schema | **consumers** |
| `BACKWARD_TRANSITIVE` | **all** versions | The same, for data written with **any** earlier schema | consumers |
| `FORWARD` | the latest version | Consumers on the **previous** schema can read data written with the **new** schema | **producers** |
| `FORWARD_TRANSITIVE` | all versions | The same, for any earlier schema | producers |
| `FULL` | the latest version | Both of the above, with the previous version | any order |
| `FULL_TRANSITIVE` | all versions | Both, with every version | any order |
| `NONE` | nothing | No check | - |

What each mode allows:

| Change | BACKWARD | FORWARD | FULL |
|---|---|---|---|
| Add a field **with** a default | ok | ok | ok |
| Add a field **without** a default | **no** | ok | **no** |
| Delete a field **with** a default | ok | ok | ok |
| Delete a field **without** a default | ok | **no** | **no** |
| Widen a type (`int` to `long`) | ok | **no** | **no** |
| Narrow a type (`double` to `float`) | **no** | ok | **no** |
| Add an enum symbol (no enum `default`) | ok | **no** | **no** |
| Rename a field (no alias) | **no** | **no** | **no** |
| Reorder fields | ok | ok | ok |

Why: BACKWARD means the **reader is the new schema**, so anything the new schema needs that old data lacks (a field without a default, a narrower type) is rejected. FORWARD turns this round: the **reader is the old schema**, so anything the old schema needs that new data lacks (a deleted field without a default) is rejected.

* **Transitive:** the non-transitive modes only look at the latest version. With a history of v1, v2, a v3 can pass against v2 and still be unreadable for data from v1 (for example, a field removed in v2 and added back with another type in v3). Use `_TRANSITIVE` when consumers may **replay the whole topic** or old data stays around.
* The level is set per registry (`/config`) or per subject (`/config/{subject}`). The subject setting wins.
* The check runs in the **registry** when a version is registered. `POST /compatibility/...` runs the same check without registering anything.

## 5. Serializers and deserializers

The Confluent `KafkaAvroSerializer` / `KafkaAvroDeserializer` do the work. Settings that matter:

| Setting | Default | Effect |
|---|---|---|
| `schema.registry.url` | none | where the registry is. Required |
| `auto.register.schemas` | `true` | the **serializer** registers a schema it has not seen. Set to `false` in production, and register schemas from CI, so an application cannot change a contract by accident. Then an unknown schema makes `send()` fail |
| `use.latest.version` | `false` | serialise with the latest registered version of the subject instead of the object's own schema. Use together with `auto.register.schemas=false` |
| `specific.avro.reader` | `false` | `false` returns `GenericRecord`; `true` returns the generated class (`SpecificRecord`) |
| `value.subject.name.strategy` | `TopicNameStrategy` | see section 3 |
| `basic.auth.credentials.source`, `basic.auth.user.info` | none | authentication for Confluent Cloud (`USER_INFO` and `<key>:<secret>`) |

Behaviour:

* **Producer:** on the first record with a given schema, the serializer calls the registry (register, or look up the ID) and **caches** `schema -> ID`. Later records need no call. A failure (409 incompatible, 40401 subject not found with `auto.register.schemas=false`, registry down on a new schema) shows up as a `SerializationException` from `send()`, **before** anything reaches the broker.
* **Consumer:** the deserializer reads the ID from the message, fetches the writer schema once (`GET /schemas/ids/{id}`) and **caches** it. Records keep being readable while the registry is down, **unless they carry an ID the consumer has not seen yet**.
* With `specific.avro.reader=false` the record is a `GenericRecord` with the **writer's** schema. A default is filled in only when a **reader** schema that contains the field is used (a generated class with `specific.avro.reader=true`).

## 6. Wire format

Every value written by the Confluent serializer starts with a 5-byte header:

```text
byte 0      magic byte, always 0
bytes 1-4   schema ID, big-endian 4-byte int
bytes 5-    the Avro binary payload (fields in order, no names)
```

* A consumer that does not use the Confluent deserializer (a console consumer, a plain `ByteArrayDeserializer`) sees these bytes as noise. `kafka-avro-console-consumer` decodes them.
* The key is **not** part of the value's format. With a `StringSerializer` key there is no key subject at all.
* If the first byte is not `0`, you are not reading the Confluent format (`Unknown magic byte!`).

## What the exam likes to ask
* Which mode lets consumers be upgraded first (BACKWARD) and which producers first (FORWARD)?
* Is adding a field without a default allowed under BACKWARD? (No.) Under FORWARD? (Yes.)
* The default mode and the default subject name (BACKWARD, `<topic>-value`).
* When do you need a `_TRANSITIVE` mode?
* Which naming strategy for several event types in one topic?
* What the first 5 bytes are, and where the consumer gets the schema from.
* What `auto.register.schemas=false` does.
* Who enforces compatibility (the registry, at registration time), and that the broker does not.

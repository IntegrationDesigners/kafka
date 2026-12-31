# Quiz: Schema Registry

Exam style: one correct answer unless it says otherwise. Answers: [`solutions/quiz-answers.md`](./solutions/quiz-answers.md). Questions follow [theory.md](./theory.md): why schemas and the registry (1-2), subjects and naming (3-5), compatibility (6-11), serializers and wire format (12-15).

**1.** Who rejects a record whose bytes do not match the registered schema, on a plain Apache Kafka cluster with default settings?
- A. The broker, when the record arrives
- B. The Schema Registry, when the record arrives
- C. Nobody: the broker stores any bytes, and the registry only checks schemas at registration time
- D. The consumer group coordinator

**2.** Where does Schema Registry keep its schemas?
- A. In ZooKeeper or in the KRaft controller metadata
- B. In a compacted Kafka topic, `_schemas`
- C. In a file on the registry's local disk
- D. In the `__consumer_offsets` topic

**3.** A producer uses `KafkaAvroSerializer` with the default settings and writes a value to the topic `payments`. Which subject is the schema registered under?
- A. `payments`
- B. `payments-value`
- C. The full name of the record, for example `com.shop.Payment`
- D. `payments-com.shop.Payment`

**4.** One topic holds three different event types, and each type must evolve independently. Which naming strategy fits?
- A. `TopicNameStrategy`
- B. `RecordNameStrategy`
- C. `NoneStrategy`
- D. The default is enough: the registry finds out which type it is

**5.** The same schema text is registered under two different subjects. What do you get?
- A. Two different schema IDs, and a version 1 in each subject
- B. One schema ID, and a version 1 in each subject
- C. An error, because a schema can belong to only one subject
- D. One ID and one version, shared by both subjects

**6.** What is the registry's default compatibility level?
- A. `NONE`
- B. `FORWARD`
- C. `FULL`
- D. `BACKWARD`

**7.** The subject is at `BACKWARD`. Which change to the latest schema is accepted?
- A. Add a field with no default
- B. Add a field with a default
- C. Rename a field, with no alias
- D. Change a field from `int` to `string`

**8.** The subject is at `BACKWARD`, and you want to deploy a schema that is accepted. Which upgrade order is safe?
- A. Producers first, then consumers
- B. Consumers first, then producers
- C. In any order
- D. Both at the same moment, with a rolling restart

**9.** The subject is at `FORWARD`. Which change is **rejected**?
- A. Add a field with no default
- B. Add a field with a default
- C. Delete a field that has no default
- D. Reorder the fields

**10.** The history of a subject is v1, v2, v3. The new v4 is accepted under `BACKWARD`. A new consumer must be able to replay the topic from offset 0, through data written with every version. Which is the right level to guarantee it?
- A. `BACKWARD`
- B. `FORWARD`
- C. `BACKWARD_TRANSITIVE`
- D. `FULL`

**11.** Which pairing of mode and guarantee is correct?
- A. `FORWARD`: consumers on the new schema can read old data
- B. `FORWARD`: consumers on the previous schema can read data written with the new schema
- C. `BACKWARD`: consumers on the previous schema can read new data
- D. `FULL`: consumers can read data written with any earlier version

**12.** A consumer reads a record that was written with the Confluent Avro serializer. Where does it get the schema?
- A. From the record: the full schema is in the first bytes
- B. From the broker, with the topic metadata
- C. From the registry, using the ID in the first bytes of the value
- D. From its own configuration: the schema must be set in `value.deserializer`

**13.** What are the first 5 bytes of a value written by the Confluent Avro serializer?
- A. A 4-byte schema ID, followed by a 1-byte magic number
- B. A magic byte of `0`, followed by a 4-byte schema ID
- C. A 5-byte hash of the schema
- D. A 1-byte version number, followed by the 4-byte length of the schema

**14.** A producer runs with `auto.register.schemas=false`, and the schema of its records has never been registered. What happens on `send()`?
- A. The schema is registered anyway, the first time
- B. The record is sent without a schema ID
- C. The serializer throws a `SerializationException`, and nothing is sent
- D. The broker rejects the record with `INVALID_RECORD`

**15.** (Choose **two**.) The Schema Registry stops, and the producer and consumer applications keep running. Which statements are true?
- A. A producer that already sent a record with a schema can keep sending that schema, because the serializer caches its ID
- B. All producers fail on the next `send()`, whatever they have cached
- C. A consumer that starts now and meets a schema ID it has not seen fails
- D. A consumer that has already decoded a given ID cannot decode it again, since the cache is cleared on every poll

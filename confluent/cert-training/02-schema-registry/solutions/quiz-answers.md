# Quiz answers: Schema Registry

Section numbers refer to [`theory.md`](../theory.md).

1. **C.** The broker does not know about schemas, and the registry is not on the data path: it only checks schemas when they are registered. The serializer on the producer side does the work. (Confluent Server can validate IDs on the broker, but that is not the default and not Apache Kafka.) (Theory 1)
2. **B.** In the compacted, single-partition topic `_schemas`. The registry process keeps a cache. (Theory 3)
3. **B.** `TopicNameStrategy` is the default, and a value is registered as `<topic>-value`. C is `RecordNameStrategy` and D is `TopicRecordNameStrategy`. (Theory 3)
4. **B.** `RecordNameStrategy` gives each event type its own subject (`TopicRecordNameStrategy` would also work), so each type evolves, and is checked, on its own. With `TopicNameStrategy` the three types would be versions of one subject. (Theory 3)
5. **B.** The ID is global and identifies a unique schema, so there is one ID. Versions are numbered per subject, so each subject has its own version 1. (Theory 3)
6. **D.** `BACKWARD`. (Theory 4)
7. **B.** The new schema is the reader, so a field that it adds must have a default for old data. A is rejected, C is a delete plus an add of a field without a default, and D is not a promotion. (Theory 4)
8. **B.** Under `BACKWARD` the new schema can read the old data, so the **consumers** go first. Then the producers can start writing the new schema. (Theory 4)
9. **C.** Under `FORWARD` the old schema is the reader. If the old schema needs a field and the new data does not have it, and there is no default, the old reader cannot decode the data. A and B are fine (the old reader ignores new fields), and D has no effect. (Theory 4)
10. **C.** The non-transitive `BACKWARD` only checks against the latest version, so v4 can pass against v3 and still not be able to read data written with v1. `BACKWARD_TRANSITIVE` checks against all versions. `FULL` is non-transitive too. (Theory 4)
11. **B.** `FORWARD`: the previous schema (the reader) can read the data written with the new schema. A and C have the directions swapped, and D describes `FULL_TRANSITIVE`, not `FULL`, which only looks at the previous version. (Theory 4)
12. **C.** The first bytes of the value hold only the schema ID. The deserializer fetches the schema from the registry (`GET /schemas/ids/{id}`) and caches it. (Theory 5, 6)
13. **B.** Magic byte `0`, then the schema ID as a big-endian 4-byte integer, then the Avro payload. (Theory 6)
14. **C.** With `auto.register.schemas=false` the serializer only looks the schema up. If it is not found, it throws a `SerializationException` (subject or schema not found), before the record leaves the client. (Theory 5)
15. **A and C.** Serializers and deserializers cache schemas and IDs, so what is already known keeps working. New schemas on the producer side, and new IDs on the consumer side, need the registry. B and D describe a cache that does not exist. (Theory 5)

## Score yourself
13-15 correct: ready for the labs, or for the module test. 10-12: reread theory sections 4 and 5. Below 10: reread the whole theory before the labs.

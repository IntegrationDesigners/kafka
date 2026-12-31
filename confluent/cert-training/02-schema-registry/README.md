# Module 02: Schema Registry (Avro, subjects, compatibility, wire format)

**Status:** ready, with one caveat. Theory, three labs, quiz and solutions are written, and the Java tools compile. The labs were **not run against a live Schema Registry** (the container host was not available when they were written), and the Cloud track was not run on a real Cloud cluster. The compatibility answers in Lab 03 were computed with the registry's own Avro compatibility code (`AvroSchema.isBackwardCompatible`, library 7.6.0). Everything else in the solutions follows the documented behaviour of the serializers and the REST API.

**Goal:** know what the registry stores and what travels in a message, how a subject is named, and be able to predict whether a schema change is accepted under each compatibility mode and in which order producers and consumers must be upgraded.

**Exam topics covered:** why schemas, Avro basics (records, defaults, unions, enums, type promotion), subjects and naming strategies (`TopicNameStrategy`, `RecordNameStrategy`, `TopicRecordNameStrategy`), compatibility modes (`BACKWARD`, `FORWARD`, `FULL`, `NONE` and the `_TRANSITIVE` variants), schema evolution rules, serializers and deserializers (`auto.register.schemas`, `use.latest.version`, `specific.avro.reader`), wire format (magic byte + schema ID), and the REST API.

| Step | Level | File | Time |
|---|---|---|---|
| Read | - | [theory.md](./theory.md) | 30 min |
| Lab 01: produce and consume Avro, subjects and the wire format | 2 Gaps | [lab-01.md](./lab-01.md) | 40 min |
| Lab 02: a change the registry rejects, and one it accepts | 3 Problem | [lab-02.md](./lab-02.md) | 40 min |
| Lab 03: predict the compatibility result, then check it | 3 Problem | [lab-03.md](./lab-03.md) | 40 min |
| Quiz | 5 | [quiz.md](./quiz.md) | 15 min |
| Cloud track | - | [cloud-track.md](./cloud-track.md) | 30 min |

Needs the environment from [`environment/setup.md`](../environment/setup.md) running, including the `schema-registry` container (http://localhost:8081), and [Module 01-a Producers](../01-a-producers/) and [01-b Consumers](../01-b-consumers/) for the client basics.

Solutions: [`solutions/`](./solutions/). Starter code and tools: [`java/src/main/java/training/module02/`](../java/src/main/java/training/module02/). Schema files: [`java/src/main/resources/avro/`](../java/src/main/resources/avro/).

## Design decisions
* **Avro only**, with `GenericRecord`. The exam also mentions Protobuf and JSON Schema, which follow the same registry model. `GenericRecord` keeps the starters compilable with no code generation step, and keeps the focus on the registry.
* **Confluent's own registry**, run locally (`cp-schema-registry:7.6.0`, the same version as the brokers). It is free to run and needs no Confluent account.
* The registry is queried with `Invoke-RestMethod` (PowerShell), never with `curl`, which is an alias of `Invoke-WebRequest` in Windows PowerShell.

## Theory outline (`theory.md`)
- **Why schemas:** the contract, the size of Avro binary, and where enforcement happens (serializer and registry, never the broker).
- **Avro:** records, defaults and optional unions, type promotion, and writer schema vs reader schema, which is what every evolution rule is about.
- **Registry:** subjects, versions vs IDs, the `_schemas` topic, soft and hard delete, the REST calls and error codes.
- **Compatibility:** each mode as a question of "who is the reader", the allowed-changes table, transitive vs non-transitive, upgrade order.
- **Serializers and wire format:** the settings that matter, what is cached, and the 5-byte header.

## Lab design notes
- **Lab 01 (producer, consumer, bytes, naming):** finish the Avro producer and consumer, decode the magic byte and schema ID from the raw record, and compare the subjects that the three naming strategies create.
- **Lab 02 (rejection and fix):** register a version without a default and get a 409, read the reason (`READER_FIELD_MISSING_DEFAULT_VALUE`), fix it with a default, then switch the subject to `FORWARD` and see the same kind of change give the opposite answer.
- **Lab 03 (prediction):** a 11 x 6 table filled in from the rules alone, then checked against the registry with `CompatMatrix`. The candidates include a type promotion in each direction, an enum symbol, a rename, a reorder, and one that only the transitive modes reject.

## A note on the numbers in these labs
Schema IDs depend on what was registered before (a fresh registry starts at 1), and offsets, partitions and byte totals depend on your run. Stable signals: the subject names, the version numbers, the `ok` and `FAIL` pattern of the matrix, the HTTP 409 and the names of the incompatibilities. `podman compose down` deletes every schema, because the registry stores them in a Kafka topic of the same cluster.

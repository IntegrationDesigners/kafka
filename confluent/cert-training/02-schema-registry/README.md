# Module 02: Schema Registry (planned)

**Exam topics:** why schemas, Avro basics, subjects and naming strategies, compatibility modes (BACKWARD, FORWARD, FULL, and the TRANSITIVE variants), schema evolution rules, serializers and deserializers, wire format (magic byte + schema ID).

| Lab | Level | Idea |
|---|---|---|
| 01 | 2 | Produce and consume Avro with the Schema Registry serializer |
| 02 | 3 | Make a change that the registry rejects, then make a compatible change |
| 03 | 3 | Predict the compatibility result for a list of schema changes, then check it against the registry |

Needs a Schema Registry container (to be added to `environment/docker-compose.yml`) or the Cloud Schema Registry.

# Solution: Lab 02 (a change the registry rejects, and one it accepts)

> The module was written **without** a running Schema Registry. The compatibility answers were checked with the registry's own Avro compatibility code (`AvroSchema.isBackwardCompatible` from the 7.6.0 client library, the logic the registry uses). The HTTP details (status and error text) come from the documented REST API. The values (IDs) are examples.

Start state: subject `orders-avro-value` with version 1 (`order-v1`), global level `BACKWARD`.

```text
PS> Invoke-RestMethod "$sr/config"
compatibilityLevel
------------------
BACKWARD
```
`GET /config/orders-avro-value` without `?defaultToGlobal=true` answers 404 (the subject has no setting of its own). With it, you get the effective level, `BACKWARD`.

## Part A
```text
INCOMPATIBLE: order-v2-no-default would be rejected for orders-avro-value
  {errorType:'READER_FIELD_MISSING_DEFAULT_VALUE', description:'The field 'currency' at path '/fields/3' in the %s schema has no default value and is missing in the %s schema', additionalInfo:'currency'}
```
The producer prints `REJECTED by the serializer: Schema being registered is incompatible with an earlier schema for subject "orders-avro-value", details: [...]; error code: 409`. `versions` is still `[1]`.

1. **409**, `Schema being registered is incompatible with an earlier schema`. The reason names the field `currency` and the rule `READER_FIELD_MISSING_DEFAULT_VALUE`: a field of the **reader** schema that is **missing in the writer's data** and has no default.
2. A consumer on the new schema (the reader) expects a `currency` in every record. Version 1 records, which are still in the topic, have none, and the schema gives no value to use instead. The consumer would not know what to put in the field, so the registry refuses the new schema.
3. In the **registry** (it answered the producer's registration request with 409), reported by the **serializer** inside `send()`. The broker never sees the record. Nothing reached the topic, and the subject still has only version 1.
4. `BACKWARD`, the registry-wide default (`GET /config`). Nobody set it for the subject, so the subject uses the global level.

## Part B
```text
COMPATIBLE: order-v2 would be accepted as the next version of orders-avro-value
sent {"orderId": "o-1", "customer": "customer-1", "amount": 10.0, "currency": "USD"} to orders-avro-0 @1
...
PS> Invoke-RestMethod "$sr/subjects/orders-avro-value/versions"
1
2
```
The consumer prints the old records with `fields=[orderId, customer, amount]` and the new ones with `fields=[orderId, customer, amount, currency]`.

1. The new field has a **default**. A new-schema reader that finds no `currency` in the old data uses `"EUR"`. The rule: under `BACKWARD`, a field that you add must have a default, so that the new reader can read data from the old writer.
2. No. A `GenericRecord` consumer is decoded with the **writer's** schema, so a v1 record has the v1 fields. The default is applied when the **reader** schema has a field that the **writer** schema lacks. To see `currency=EUR` in old records, decode with a reader schema that contains `currency`: a generated class of v2 with `specific.avro.reader=true`.
3. **Consumers first.** A consumer on v2 can read v1 and v2 data, so the producer can then move to v2. If a producer moves first, a consumer that still has v1 receives records with a field it does not know. Avro resolution **ignores** an unknown writer field, so in this particular case the old consumer survives. But `BACKWARD` does not guarantee that, and the next change (a deleted field without a default) would break it.
4. Two. ID 1 for v1, which is on the old records, and ID 2 for v2. (The IDs are higher if you registered other schemas first.) Identical re-registrations never create a new ID.

## Part C
```text
FORWARD:   INCOMPATIBLE: order-v3-drop-customer would be rejected for orders-avro-value
             {errorType:'READER_FIELD_MISSING_DEFAULT_VALUE', description:'The field 'customer' at path '/fields/1' ...', additionalInfo:'customer'}
BACKWARD:  COMPATIBLE: order-v3-drop-customer would be accepted as the next version of orders-avro-value
```
`order-v2-no-default` against v2 under `BACKWARD` is **COMPATIBLE**.

1. Under `FORWARD` the **reader is the previous schema** (v2), which still demands `customer` (no default). New data from v3 has none, so it is rejected. Under `BACKWARD` the **reader is the new schema** (v3), which has no `customer`: a field that the writer has and the reader does not know is simply ignored, so it is accepted.
2. `FORWARD`: **producers** first. The new schema's data must be readable by consumers that are still on the old one, so you can move the producers while the consumers wait. With `FULL` (or the `FULL_TRANSITIVE`) the order does not matter, because the change is safe in both directions.
3. Version 2 **already contains** `currency`, so for `order-v2-no-default` against v2 the only difference is that the default is gone, and all the data in v2 has the field. A reader needs a default only for data that lacks the field. (The same file against v1 was rejected, because v1 data has no `currency`.)
4. `FORWARD`: consumers can only be upgraded rarely, for example mobile apps or a vendor's consumers, while you control the producers and add fields. `FULL`: independent teams that deploy producers and consumers in any order, and neither may break the other. (A `_TRANSITIVE` mode if old records are replayed.)

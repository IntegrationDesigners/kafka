# Cloud track: Module 02

Same code, different connection settings. Set up `config/cloud.properties` as described in [Module 00's Cloud track](../00-fundamentals/cloud-track.md), then **uncomment** the three Schema Registry lines in it (`schema.registry.url`, `basic.auth.credentials.source`, `basic.auth.user.info`). The file is gitignored: never paste keys anywhere else.

> This track was **not** run against a real Confluent Cloud cluster when it was written, because that needs your credentials. Treat the differences below as what to check, and tell the course owner what differs.

You need a Schema Registry in your Cloud **environment** (turn on Stream Governance for the environment) and a **Schema Registry API key**. It is a different key from the Kafka cluster key. Its endpoint is on the environment's page, and looks like `https://psrc-xxxxx.region.provider.confluent.cloud`.

The Java tools read these three lines through `Config.loadWithRegistry()` and pass the `basic.auth.*` settings on to the serializers, so the same classes run unchanged. Add `-Dconfig=../config/cloud.properties` to the `java` command, for example:
```powershell
java -Dconfig=../config/cloud.properties -cp $cp training.module02.AvroOrderProducer orders-avro order-v1 5
```

| Lab | Cloud |
|---|---|
| 01 | Works, with the changes below. The optional step that stops the registry is **not possible**: skip Part B's optional block and its question 4. Part C's `kafka-avro-console-consumer` is not needed: `WireFormatDump` is enough. |
| 02 | Works. The `PUT` and `DELETE` on `/config/...` need an API key that is allowed to change the configuration. |
| 03 | Works. It creates six subjects and registers two versions in each, then you delete them. Check the schema limit of your Stream Governance package first. |

## Calling the REST API
The calls need basic authentication. Read the URL and the key from your properties file, instead of typing them in:
```powershell
$sr = (Select-String -Path ../config/cloud.properties -Pattern '^schema.registry.url=(.*)$').Matches[0].Groups[1].Value
$userInfo = (Select-String -Path ../config/cloud.properties -Pattern '^basic.auth.user.info=(.*)$').Matches[0].Groups[1].Value
$h = @{ Authorization = 'Basic ' + [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes($userInfo)) }
Invoke-RestMethod "$sr/subjects" -Headers $h
```
Add `-Headers $h` to every `Invoke-RestMethod` in the labs. For the `-Method Put` call, keep `-ContentType` as well.

## Things to check on Cloud
* **Topics:** automatic topic creation is off. Create `orders-avro`, `orders-topic`, `orders-record` and `orders-trecord` in the console or with the Confluent CLI (3 partitions, no replication settings). That also applies to `orders-avro-new` in Lab 01 Part A: the producer asks for the topic's metadata **before** it serialises, so without the topic it waits (60 s by default) and fails with a timeout instead of showing the registry error.
* **Schema IDs:** they are larger than in a fresh local registry, and not 1, 2, ... Compare the IDs among themselves (same schema, same ID), not with the numbers in the solutions.
* **Default compatibility:** a new Cloud environment starts at `BACKWARD` as well. Check it with `GET /config`. Someone may have changed it.
* **Error text:** the registry is the same software, so the 409 and the 404 with `40401` are the same. The exact wording may differ.
* **Lab 02 Part C:** if `PUT /config/{subject}` is refused (401 or 403), your key has no permission to change the compatibility level. Use a key with a role that does, or read the answers in [`solutions/lab-02.md`](./solutions/lab-02.md).
* **Lab 01 Part C:** `WireFormatDump` reads the raw bytes with the Kafka settings only, so it needs no registry settings. The schema ID it prints is what you pass to `GET /schemas/ids/<id>`.
* **Soft and hard delete:** both work on Cloud. A soft-deleted subject still counts against the limits until it is hard-deleted.

## Clean up
Delete the subjects of the clean-up sections (use `-Headers $h` on every call), the topics, and the API keys you created for the course. Delete the environment's Schema Registry or the cluster when you finish the course, to avoid charges.

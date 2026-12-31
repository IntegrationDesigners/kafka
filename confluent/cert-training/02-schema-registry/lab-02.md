# Lab 02 (Level 3): a change the registry rejects, and one it accepts

**Scenario:** the orders team needs a `currency` field. A teammate adds it to the schema and deploys the producer. Every send fails and the deploy is rolled back. Nobody touched the registry or the topic.

**Goal:** reproduce the rejection, read the reason, make a change that is accepted, and then see how the compatibility mode decides what is allowed and in which order you must upgrade.
**Needs:** the environment, and [Lab 01](./lab-01.md) done (its `orders-avro` topic and the `orders-avro-value` subject with version 1). **Rule:** this lab only runs client processes and registry calls.

```powershell
$k = 'kafka-1:29092'
$sr = 'http://localhost:8081'
cd confluent/cert-training/java
mvn -q compile dependency:build-classpath "-Dmdep.outputFile=cp.txt"
$cp = "target/classes;" + (Get-Content cp.txt)
# if you did not keep Lab 01's data:
podman exec kafka-1 kafka-topics --bootstrap-server $k --create --if-not-exists --topic orders-avro --partitions 3 --replication-factor 3 --config min.insync.replicas=2
java -cp $cp training.module02.AvroOrderProducer orders-avro order-v1 3
Invoke-RestMethod "$sr/config"                                        # the registry-wide level
Invoke-RestMethod "$sr/config/orders-avro-value?defaultToGlobal=true"  # the effective level for this subject
```

The files are in [`src/main/resources/avro/`](../java/src/main/resources/avro/): `order-v1` (the registered one), `order-v2-no-default` (adds `currency`, a string, **no default**), `order-v2` (adds `currency` **with** the default `"EUR"`) and `order-v3-drop-customer` (v2 without `customer`).

## Part A (Level 3): get it rejected

Ask the registry first, without registering anything, using [`SchemaCompatChecker.java`](../java/src/main/java/training/module02/SchemaCompatChecker.java) (`SchemaCompatChecker <subject> <schemaName>`), then do what the teammate did:

```powershell
java -cp $cp training.module02.SchemaCompatChecker orders-avro-value order-v2-no-default
java -cp $cp training.module02.AvroOrderProducer orders-avro order-v2-no-default 3
Invoke-RestMethod "$sr/subjects/orders-avro-value/versions"
```

**Questions A**
1. What is the HTTP status behind the failure, and what does the message say? Which field is the problem and which Avro rule does the reason name?
2. Explain in plain words why a consumer that has the **new** schema could not read the **old** records.
3. Where does the failure happen: in the broker, in the registry or in the producer? Did anything reach the topic? How many versions does the subject have now?
4. Which compatibility mode applies here and where did it come from? You never set one.

## Part B (Level 3): find a change that is accepted

Fix the schema without changing what the field is. Check it, produce with it, then read the topic.

```powershell
java -cp $cp training.module02.SchemaCompatChecker orders-avro-value order-v2
java -cp $cp training.module02.AvroOrderProducer orders-avro order-v2 3
Invoke-RestMethod "$sr/subjects/orders-avro-value/versions"
java -cp $cp training.module02.AvroOrderConsumer lab02-reader orders-avro
```

**Questions B**
1. What made the new schema acceptable? Give the rule as a sentence about readers and writers.
2. The topic now holds records of two schemas. Look at the field names the consumer prints for the old records and for the new ones. Do the old records show `currency`? Explain with "writer schema" and "reader schema". What would you have to change for an old record to show `currency=EUR`?
3. Under `BACKWARD`, which side do you upgrade first, the producers or the consumers? What goes wrong if you do it the other way round with a consumer that still has v1?
4. How many schema IDs have been created in total in this lab? Which of them is on the old records?

## Part C (Level 3): change the mode, change the rules

Switch this subject to `FORWARD` and check `order-v3-drop-customer`. Then switch back.

```powershell
Invoke-RestMethod -Method Put "$sr/config/orders-avro-value" -ContentType 'application/vnd.schemaregistry.v1+json' -Body '{"compatibility":"FORWARD"}'
java -cp $cp training.module02.SchemaCompatChecker orders-avro-value order-v3-drop-customer
Invoke-RestMethod -Method Delete "$sr/config/orders-avro-value"      # back to the registry-wide level
java -cp $cp training.module02.SchemaCompatChecker orders-avro-value order-v3-drop-customer
```

Then, still on `BACKWARD`, check `order-v2-no-default` again against the **new** latest version (v2), and think about why the answer differs from Part A. Do not register anything.

**Questions C**
1. The same change, dropping `customer`, gives opposite answers in the two modes. Explain each answer by saying who the reader is.
2. Under `FORWARD`, which side do you upgrade first? Under which mode do the upgrade order and the timing not matter?
3. Part A's change against v1 was rejected. Against v2 it is accepted under `BACKWARD`. Why? (What does v2 already contain?)
4. Name one real situation where you would pick `FORWARD` and one where you would pick `FULL`.

Solution: [`solutions/lab-02.md`](./solutions/lab-02.md).

## Clean up
```powershell
foreach ($s in 'orders-avro-value') {
    Invoke-RestMethod -Method Delete "$sr/subjects/$s" | Out-Null
    Invoke-RestMethod -Method Delete "$sr/subjects/${s}?permanent=true" | Out-Null
}
podman exec kafka-1 kafka-topics --bootstrap-server $k --delete --topic orders-avro
podman exec kafka-1 kafka-consumer-groups --bootstrap-server $k --delete --group lab02-reader
```

## Check yourself
You can read a 409 from the registry, name the rule behind it, and fix a schema with a default rather than by loosening the compatibility mode.

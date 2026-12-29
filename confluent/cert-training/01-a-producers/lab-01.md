# Lab 01 (Level 2, Gaps): conflicting idempotence configs

**Goal:** find out which producer settings the client **rejects at startup** (`ConfigException`) and which it **adjusts silently**.
**Needs:** nothing running. The producer is only created, never used, so no topic is needed. (Keep the cluster up if you are continuing with Lab 02.)

## Step 1: predict first

Fill in the "My prediction" column (OK / `ConfigException` / silently adjusted) **before** you run anything. This is what the exam asks.

| # | Settings | My prediction |
|---|---|---|
| 1 | `enable.idempotence=true` | |
| 2 | `enable.idempotence=true` + `acks=0` | |
| 3 | `enable.idempotence=true` + `acks=1` | |
| 4 | `enable.idempotence=true` + `retries=0` | |
| 5 | `enable.idempotence=true` + `delivery.timeout.ms=1000` (below `linger.ms` + `request.timeout.ms`) | |
| 6 | `enable.idempotence=true` + `max.in.flight.requests.per.connection=5` | |
| 7 | `enable.idempotence=true` + `max.in.flight.requests.per.connection=6` | |
| 8 | `enable.idempotence=false` + `delivery.timeout.ms=1000` | |
| 9 | `enable.idempotence=false` + `retries=3` + `max.in.flight.requests.per.connection=5` | |
| 10 | `enable.idempotence` **not set** + `acks=1` | |
| 11 | `enable.idempotence` **not set** + `max.in.flight.requests.per.connection=6` | |

## Step 2: finish the program

Open [`IdempotenceConfigLab.java`](../java/src/main/java/training/module01/IdempotenceConfigLab.java). Two cases are in place. Finish the `TODO`s by adding the other rows of the table. `tryConfig(...)` already builds the producer and prints `OK` or the exception.

## Step 3: run it, with the producer's own log

```powershell
cd confluent/cert-training/java
mvn -q compile exec:java "-Dexec.mainClass=training.module01.IdempotenceConfigLab" "-Dorg.slf4j.simpleLogger.log.org.apache.kafka.clients.producer.ProducerConfig=info"
```

The extra `-D` turns on the `INFO` messages of `ProducerConfig`. That is where the client says it disabled idempotence. The same run also prints the whole `ProducerConfig values:` block. Look for the `enable.idempotence = ...` line in it.

## Questions
1. Which rows threw a `ConfigException`? Which message belongs to which rule (`acks`, `retries`, in-flight, timeout)?
2. Rows 10 and 11: the producer starts. What is `enable.idempotence` really set to? Where did you see it?
3. Row 5 and row 8 behave the same. What does that tell you about the `delivery.timeout.ms` rule?
4. Why is "explicitly true" strict and "not set" forgiving?
5. Row 9 is accepted. What can go wrong in production with this combination? (Lab 03 shows it.)

Solution: [`solutions/IdempotenceConfigLab.java`](./solutions/IdempotenceConfigLab.java) and [`solutions/answers.md`](./solutions/answers.md).

## Check yourself
You can say, for any combination of `enable.idempotence`, `acks`, `retries` and `max.in.flight.requests.per.connection`, whether the producer fails, runs with idempotence, or runs without it.

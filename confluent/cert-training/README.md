# Confluent Certified Developer for Apache Kafka (CCDAK): self-paced labs

Hands-on exercises, in Java, that prepare a developer for the Confluent developer certification. Everything runs **locally by default** (a 3-broker cluster in containers). Each module also has a short **Cloud track** that runs the same code against Confluent Cloud.

> Check the topic list against the current official exam guide before you start. Confluent updates the domains from time to time. This repo is a study aid, not the exam.
> Here you can find a checklist that might help you: https://cornerbrix.atlassian.net/wiki/spaces/ID/pages/2827485234/Checklist+for+Confluent+Apache+Kafka+Developer+certification

## How it works

1. Start the environment: [`environment/setup.md`](./environment/setup.md).
2. Work through the modules in order. Each one has a `theory.md`, labs that get harder, and a `quiz.md`.
3. Try each lab before you open anything in `solutions/`.
4. Finish with the capstone and the mock exams.

## Difficulty levels

| Level | Name | What you do | Support |
|---|---|---|---|
| 1 | Guided | Follow the steps and observe the result (CLI, Kafdrop) | Exact commands |
| 2 | Guided with gaps | Complete code or config that has TODOs | Hints |
| 3 | Problem-driven | Reach a goal or fix a broken setup | Goal only |
| 4 | Capstone | Design and build a whole pipeline | Acceptance criteria |
| 5 | Exam simulation | Timed multiple-choice questions, no docs | Answer key |

## Modules

| # | Module | Levels | Status |
|---|---|---|---|
| 00 | [Fundamentals](./00-fundamentals/): topics, partitions, replication, ISR, offsets | 1, 2, 3 | Ready |
| 01-a | [Producers](./01-a-producers/): idempotence and config conflicts, acks and `min.insync.replicas`, batching and ordering on retry, compression, transactions | 2, 3 | Ready |
| 01-b | [Consumers](./01-b-consumers/): groups, assignment, rebalancing, offset commits, poison pills and DLQ, `read_committed` | 1, 2, 3 | Ready: theory, 4 labs, quiz, solutions, Cloud track (Cloud track not run on real Cloud) |
| 02 | [Schema Registry](./02-schema-registry/): Avro, subjects, compatibility modes, schema evolution, wire format | 2, 3 | Ready: theory, 3 labs, quiz, solutions, Cloud track (not run against a live registry or on real Cloud) |
| 03 | [Kafka Connect](./03-kafka-connect/): source and sink connectors, converters, SMTs, DLQ | 1, 2, 3 | Planned |
| 04 | [Kafka Streams and ksqlDB](./04-kafka-streams-ksqldb/): KStream/KTable, joins, windows, state | 2, 3 | Planned |
| 05 | [Operations, security, testing](./05-ops-security-testing/): SASL, ACLs, metrics, testing | 2, 3 | Planned |
| - | [Capstone](./capstone/) | 4 | Planned |
| - | [Mock exams](./mock-exams/) | 5 | Planned |
| - | [Cheatsheets](./cheatsheets/) | - | Planned |

## Layout

```
cert-training/
├── environment/     docker-compose.yml (3 KRaft brokers + Schema Registry + Kafdrop) and setup.md
├── config/          local.properties, cloud.properties.example (cloud.properties is gitignored)
├── java/            one Maven project; each module has a package (training.module00, ...)
├── NN-topic/        theory.md, lab-NN.md, quiz.md, cloud-track.md, solutions/
├── capstone/  mock-exams/  cheatsheets/
```

Lab code lives in `java/src/main/java/training/moduleNN/`. The finished versions live in `NN-topic/solutions/` and are not part of the Maven build, so `mvn compile` always works on the starters.

## Local or Cloud

Every Java lab reads its connection settings from a properties file:

```
cd java
mvn -q compile exec:java "-Dexec.mainClass=training.module00.PartitionDemo" "-Dexec.args=orders"
# Cloud: add  "-Dconfig=../config/cloud.properties"
```

Use local for anything that needs a broker you can break (replication, ISR, rebalancing, Connect workers). Use Cloud for security configuration, Schema Registry and Streams. Cloud does not give you broker access, and its connectors are fully managed rather than self-managed workers. See each module's `cloud-track.md` for what changes.

## Rules

* Never commit credentials. `config/cloud.properties` is gitignored. Do not store API keys anywhere else in this repo.
* Stop at most **one** broker at a time. With two down, the controller quorum is lost.
* Remove Cloud resources and run `podman compose down` when you finish, to avoid charges and leftover state.

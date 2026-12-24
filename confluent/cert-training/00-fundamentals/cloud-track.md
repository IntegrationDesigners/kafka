# Cloud track: Module 00

Goal: run the same Java code against Confluent Cloud and see what changes.

## Setup
1. Create a Basic cluster (an environment and cluster in the Confluent Cloud console) and a **Kafka API key and secret**.
2. Copy `config/cloud.properties.example` to `config/cloud.properties` and fill in the bootstrap endpoint, key and secret. This file is gitignored. Do not paste secrets anywhere else.
3. Create the topic in the console or with the Confluent CLI: `orders`, 3 partitions.

## Lab 02 on Cloud
```powershell
cd confluent/cert-training/java
mvn -q compile exec:java "-Dexec.mainClass=training.module00.PartitionDemo" "-Dexec.args=orders" "-Dconfig=../config/cloud.properties"
```
The class is the same. Only the properties differ: `security.protocol=SASL_SSL`, `sasl.mechanism=PLAIN` and `sasl.jaas.config`. These are exam material too.

## What you cannot do on Cloud
* **Lab 01** (CLI): replace the `podman exec` commands with the Confluent CLI or the console. There is no container to exec into.
* **Lab 03**: you cannot stop a broker or see broker configs. Replication is managed for you. Read the topic's `min.insync.replicas` in the console instead, and compare it with what you learned.

## Clean up
Delete the topic, and delete the cluster when you finish the whole course, to avoid charges.

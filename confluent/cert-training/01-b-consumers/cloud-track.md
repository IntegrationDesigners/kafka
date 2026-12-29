# Cloud track: Module 01-b

Same code, different connection settings. Set up `config/cloud.properties` as described in [Module 00's Cloud track](../00-fundamentals/cloud-track.md). The file is gitignored: never paste keys anywhere else.

> This track was **not** run against a real Confluent Cloud cluster when it was written, because that needs your credentials. Treat the differences below as what to check, and tell the course owner what differs.

All four labs only start client processes, so none of them needs a broker to be stopped: **every lab can run on Cloud**. What differs is how you run the CLI tools, and a few limits that Cloud may enforce.

| Lab | Cloud |
|---|---|
| 01 | Works. Check that your cluster accepts the `session.timeout.ms` of 30 s used by the tool (see below). |
| 02 | Works, with the CLI changes below. Part C's `kafka-delete-records` may not be allowed on your cluster. |
| 03 | Works unchanged: it is only a client. |
| 04 | Works, with the CLI changes below. Part C needs a Cloud topic for `orders-tx` and `payments-tx`. |

## Running the Java tools
Add `-Dconfig=../config/cloud.properties` to the `java` command, for example:
```powershell
java -Dconfig=../config/cloud.properties -cp $cp training.module01consumers.GroupMember groups-demo g-range range -
```

## Running the CLI tools
Create topics in the console or with the Confluent CLI (partition counts as in each lab; leave out the replication settings, Cloud manages them). For `kafka-consumer-groups`, `kafka-console-consumer` and `kafka-console-producer` copy your properties file into the container, run, and delete it again:
```powershell
podman cp config/cloud.properties kafka-1:/tmp/cloud.properties
podman exec kafka-1 kafka-consumer-groups --bootstrap-server <your bootstrap server> --command-config /tmp/cloud.properties --describe --group g-range
podman exec kafka-1 rm /tmp/cloud.properties
```
Use `--command-config` for `kafka-consumer-groups`, `--consumer.config` for the console consumer and `--producer.config` for the console producer. Use your cluster's bootstrap server from the properties file, not `kafka-1:29092`. The same applies to `kafka-run-class kafka.tools.GetOffsetShell` (`--command-config`).

## Things to check on Cloud
* **Session timeout limits:** Confluent Cloud may restrict `session.timeout.ms` to a range. If a consumer fails to join with `InvalidSessionTimeoutException`, use a value inside the range your cluster documents, and adjust the numbers in the lab answers accordingly. Lab 01 (Part D, static membership) and Lab 02 rely on short timeouts to finish quickly.
* **Lab 01, eviction time:** you cannot watch the broker side, but the consumer logs are the same. Compare the time between killing a consumer and the `REVOKED` on the remaining one.
* **Lab 02 Part C, step 2:** `kafka-delete-records` (deleting records to simulate retention) may be rejected. If so, read [`solutions/lab-02.md`](./solutions/lab-02.md) for the observed results, and instead check what `auto.offset.reset` does on a new group.
* **Lab 04 Part C:** transactions work on Cloud as a normal part of the protocol. The lag will be higher in absolute terms due to the network, but the pattern (0 messages received, lag fixed at the LSO) is the same. The `hold` mode keeps the transaction open for 30 s, which is below the default `transaction.timeout.ms`.
* **Latency:** all the "x seconds" in the lab answers (session eviction, rebalance duration, commit time) are for a local network. Cloud adds round-trip time, so treat only the **sequence of events** as the expected result.

## Clean up
Delete the topics and consumer groups you created (`groups-demo`, `offsets-demo`, `offsets-expire`, `slow-demo`, `payments-json`, `payments-dlq`, `orders-tx`, `payments-tx`). Delete the cluster when you finish the course.
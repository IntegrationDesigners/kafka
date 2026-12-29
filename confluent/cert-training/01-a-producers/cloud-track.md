# Cloud track: Module 01-a

Same code, different connection settings. Set up `config/cloud.properties` as described in [Module 00's Cloud track](../00-fundamentals/cloud-track.md). The file is gitignored: never paste keys anywhere else.

> This track was **not** run against a real Confluent Cloud cluster when it was written, because that needs your credentials. Treat the differences below as what to check, and tell the course owner what differs.

| Lab | Cloud |
|---|---|
| 01 | Works unchanged. It only validates configs and needs no cluster. |
| 02 | See below. Part C (shrinking the ISR) is not possible. |
| 03 | Part A works. Part B (stopping the leader) is not possible. |
| 04 | Works unchanged. |
| 05 | Works, with the changes below. Parts C and D only need client processes, so they run on Cloud too. |

## Lab 02 on Cloud
* `kafka-producer-perf-test` runs against Cloud if you give it the client settings. One way is to copy the file into a container, run it, and delete it again:
  ```powershell
  podman cp config/cloud.properties kafka-1:/tmp/cloud.properties
  podman exec kafka-1 kafka-producer-perf-test --topic coffee-shop-orders-durability --num-records 50000 --record-size 1024 --throughput -1 --producer.config /tmp/cloud.properties --producer-props acks=all
  podman exec kafka-1 rm /tmp/cloud.properties
  ```
  Do not add `bootstrap.servers=kafka-1:29092` to `--producer-props`: the Cloud endpoint comes from your properties file.
* Create the topic in the console or with the Confluent CLI. Check the topic's `min.insync.replicas` in the console before you start, as it may be managed for you.
* Compare Part B with your local numbers. Latency is higher on Cloud because of the network to the region. That makes `acks=all` and `acks=1` closer in relative terms.
* **Skip Part C.** You cannot stop a broker. If your cluster lets you set `min.insync.replicas` on the topic, you can read it back and discuss what it would do.

## Lab 03 on Cloud
* Part A: run the perf test through the container as above (add `linger.ms` and `batch.size` in `--producer-props`). The 20 ms of `linger.ms` is a smaller share of total latency, since a round trip to Cloud takes longer than a local one.
* Part B: you cannot stop the leader, so you cannot reproduce the reordering. Run the two Java tools anyway with `-Dconfig=../config/cloud.properties` to confirm that a normal run has no reordering. Reread the local results in [`solutions/lab-03.md`](./solutions/lab-03.md).

## Lab 04 on Cloud
```powershell
cd confluent/cert-training/java
mvn -q compile exec:java "-Dexec.mainClass=training.module01.CompressionBench" "-Dexec.args=orders-compression" "-Dconfig=../config/cloud.properties"
```
Compare the **ratio** column with your local run (it should be nearly identical, since it depends on your data). Then think about what changes: the network is now the internet, and data transfer is a cost factor on Cloud, so fewer bytes sent has a direct benefit.

## Lab 05 on Cloud
* Create `orders-tx` and `payments-tx` in the console or with the Confluent CLI (1 partition each).
* Run the Java producer with `-Dconfig=../config/cloud.properties` added to the `java` command, for example `java -Dconfig=../config/cloud.properties -cp $cp training.module01.TransactionalOrderProducer order-service-1 commit`. Transactions are part of the Kafka protocol, so the code is the same.
* For Part B, read the topic with the console consumer in the container as in Lab 02, adding `--consumer.config /tmp/cloud.properties` and `--isolation-level read_committed` (then `read_uncommitted`). The end-offset command (`GetOffsetShell`) needs `--command-config /tmp/cloud.properties`. Delete the copied file afterwards.
* Part C (blocked `read_committed` readers) and Part D (fencing) behave as they do locally. You cannot inspect `__transaction_state`, since the cluster is managed.

## Clean up
Delete the topics you created. Delete the cluster when you finish the course.

# Lab 04 (Level 2, Gaps): compression on realistic coffee-shop payloads

**Goal:** measure what each `compression.type` saves in bytes and what it costs in CPU and time, on JSON that looks like real orders.
**Needs:** the 3-broker environment.

## The data
[`OrderPayloads`](../java/src/main/java/training/module01/OrderPayloads.java) generates 25,000 JSON orders (customer, store, 1 to 4 item lines, VAT lines, total). The structure repeats, which is typical for business events and compresses well. It uses a fixed seed, so you and a colleague send the same data.

## Task
Open [`CompressionBench.java`](../java/src/main/java/training/module01/CompressionBench.java). It already sends the orders with each of `none`, `lz4`, `snappy`, `zstd` and `gzip` (with a warm-up per codec), and measures elapsed time, process CPU time and the average callback latency. Finish the one `TODO`: **`metric(...)`** must find a producer metric by name in the `producer-metrics` group.

You need two metrics:
* `outgoing-byte-total`: bytes actually sent over the network (this is what the broker receives)
* `compression-rate-avg`: **compressed size / original size**. Lower is better; `1.000` means no compression.

Create the topic and run:

```powershell
podman exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --create --topic orders-compression --partitions 3 --replication-factor 3 --config min.insync.replicas=2
cd confluent/cert-training/java
mvn -q compile exec:java "-Dexec.mainClass=training.module01.CompressionBench" "-Dexec.args=orders-compression"
```

The program sends the 25,000 orders ten times per codec (`rounds`), so each run lasts long enough to measure. Run it **twice**.

## Fill in the table (your numbers)

| codec | bytes sent | ratio | elapsed ms | CPU ms | avg latency ms |
|---|---|---|---|---|---|
| none | | 1.000 | | | |
| lz4 | | | | | |
| snappy | | | | | |
| zstd | | | | | |
| gzip | | | | | |

## Questions
1. Which columns are **stable** between your two runs, and which move? Which can you trust?
2. Which codec gives the best ratio on this data? Is it the one you expected from the usual advice?
3. `none` is probably **not** the fastest. Why can compression make the run faster, on a laptop, with a local cluster?
4. The CPU column is the CPU of the whole JVM process. What else is in there besides compression? (Hint: JIT, the network thread.)
5. Run with a smaller batch: change `linger.ms` to 0 in the program. What happens to the ratio, and why?
6. Where would you configure compression so that **all** producers use it without changing code, and what does the broker do with a batch that arrives already compressed?

Solution: [`solutions/CompressionBench.java`](./solutions/CompressionBench.java) and [`solutions/lab-04.md`](./solutions/lab-04.md).

## Check yourself
You can choose a codec for a given workload (CPU-bound vs network-bound) and justify it with ratio, CPU and latency.

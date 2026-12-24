# Solution: Lab 04

Example run on one laptop (25,000 orders x 10 rounds, 352 bytes of JSON each, 90.7 MB uncompressed, `linger.ms=20`). Your CPU and time columns will differ. The **ratios were the same in every run**.

| codec | bytes sent | ratio | elapsed ms | CPU ms | avg latency ms |
|---|---|---|---|---|---|
| none | 90.7 M | 1.000 | ~1,050 | ~3,000 | ~285 |
| lz4 | 16.1 M | 0.178 | ~370 | ~1,900 | ~10 |
| snappy | 16.1 M | 0.177 | ~300 | ~500 | ~9 |
| zstd | 8.3 M | 0.091 | ~405 | ~470 | ~6.5 |
| gzip | 7.1 M | 0.078 | ~1,480 | ~1,600 | ~21 |

1. **Stable:** bytes sent and ratio. **Noisy:** CPU and latency (JIT, garbage collection, other processes). Trust the ratio, and compare the other columns only as rough ranking.
2. `gzip` was best at about 0.078, `zstd` close behind at about 0.091. The usual advice is "zstd gives the best ratio". Here `gzip` is slightly better because the data is synthetic and extremely repetitive (a few stores, six items, fixed field names). On real, more varied data the result can differ. Measure with your own payloads.
3. Here the network and the broker are the bottleneck, not the CPU. Sending 90 MB through the container network takes longer than compressing it, so fewer bytes means less waiting. On a fast network with a CPU-bound producer the order could reverse.
4. JIT compilation, garbage collection, the producer's network thread and the serializer. The measurement is the whole process.
5. With `linger.ms=0` the ratio got slightly worse and CPU went up in a test run (for example `zstd` 0.091 to 0.098, `gzip` 0.078 to 0.089). Compression works per batch, and smaller batches have less repetition to exploit. The effect was small here, because a producer sending as fast as it can fills batches anyway. At a light load with `linger.ms=0` batches are tiny and the ratio is much worse.
6. Set `compression.type` on the **producer** (or as a default through your client configuration). The broker/topic default `compression.type=producer` keeps the batch exactly as the producer compressed it. If the topic is set to a different codec, the broker recompresses, which costs broker CPU.

## Exam takeaways
* `compression-rate-avg` is compressed / original, so lower is better.
* Compression is per batch and done by the producer. The consumer decompresses.
* Bigger batches (higher `linger.ms`) compress better.
* Pick a codec by measuring ratio, CPU and latency on your own data.

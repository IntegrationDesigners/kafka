# Quiz: Producers

Exam style: one correct answer unless it says otherwise. Answers: [`solutions/quiz-answers.md`](./solutions/quiz-answers.md).

**1.** A producer is created with `enable.idempotence=true` and `acks=1`. What happens?
- A. It starts and uses `acks=all` instead
- B. It starts with idempotence silently disabled
- C. It throws a `ConfigException` when created
- D. It starts, and the first `send()` fails

**2.** A producer is created **without** `enable.idempotence` and with `acks=1` (Java client 3.x). What happens?
- A. `ConfigException`
- B. It starts and idempotence is disabled
- C. It starts and idempotence stays enabled
- D. It starts with `acks=all`

**3.** What is the highest `max.in.flight.requests.per.connection` allowed with `enable.idempotence=true` set explicitly?
- A. 1   B. 5   C. 10   D. Unlimited

**4.** Which setting must be true for a producer config to be valid, whether or not idempotence is on?
- A. `retries > 0`
- B. `acks=all`
- C. `delivery.timeout.ms >= linger.ms + request.timeout.ms`
- D. `max.in.flight.requests.per.connection <= 5`

**5.** Idempotence is off, `retries=3`, `max.in.flight.requests.per.connection=5`. Batch N fails and is retried, while batch N+1 succeeds. What can happen?
- A. Nothing, the broker restores the order
- B. The records of batch N end up after those of N+1 (reordering)
- C. The producer throws `ConfigException`
- D. The batch is dropped without an error

**6.** RF=3, `min.insync.replicas=2`, only one replica is in sync. A producer sends with `acks=all` and default retries. What does the application eventually see?
- A. Success on the leader
- B. A `TimeoutException` after `delivery.timeout.ms` (the cause was `NotEnoughReplicas`)
- C. An immediate `NotEnoughReplicasException` and no retry
- D. The record is silently dropped

**7.** What does `NotEnoughReplicasAfterAppendException` mean?
- A. The record was never written
- B. The record was appended, but the ISR fell below the minimum before it could be acknowledged
- C. The topic does not exist
- D. `min.insync.replicas` is higher than the replication factor

**8.** A topic gets 300 records/s. `linger.ms=20`, `batch.size=262144`. What mainly decides when a batch is sent?
- A. `batch.size`
- B. `linger.ms`
- C. `buffer.memory`
- D. `acks`

**9.** `compression-rate-avg` is 0.25. What does that mean?
- A. Compressed data is 25% of the original size
- B. Compression saves 25%
- C. 25% of batches are compressed
- D. Compression took 0.25 s

**10.** Who compresses the data, and who decompresses it (default topic configuration)?
- A. The broker compresses, the consumer decompresses
- B. The producer compresses a batch, the broker stores it as is, the consumer decompresses
- C. The producer compresses and the broker decompresses
- D. Nobody, compression is only for the network

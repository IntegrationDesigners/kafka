# Module 01-a: Producers (idempotence, durability, batching, compression)

**Goal:** know exactly what a producer does with `acks`, retries, idempotence, batching and compression, and which settings the client rejects, adjusts silently, or lets you misuse.

**Exam topics covered:** `enable.idempotence` and its required settings, `acks`, `min.insync.replicas`, retries and `delivery.timeout.ms`, `max.in.flight.requests.per.connection`, ordering on retry, `linger.ms` and `batch.size`, `compression.type`, producer metrics, transactions (`transactional.id`, fencing, `read_committed`).

| Step | Level | File | Time |
|---|---|---|---|
| Read | - | [theory.md](./theory.md) | 35 min |
| Lab 01: conflicting configs (idempotence) | 2 Gaps | [lab-01.md](./lab-01.md) | 20 min |
| Lab 02: `acks` and `min.insync.replicas` under pressure | 1-3 | [lab-02.md](./lab-02.md) | 40 min |
| Lab 03: batching latency and ordering on retry | 3 Problem | [lab-03.md](./lab-03.md) | 45 min |
| Lab 04: compression on realistic payloads | 2 Gaps | [lab-04.md](./lab-04.md) | 30 min |
| Lab 05: transactions, fencing and `read_committed` | 2-3 | [lab-05.md](./lab-05.md) | 45 min |
| Quiz | 5 | [quiz.md](./quiz.md) | 15 min |
| Cloud track | - | [cloud-track.md](./cloud-track.md) | 30 min |

Needs the environment from [`environment/setup.md`](../environment/setup.md) running, and Module 00.

Solutions: [`solutions/`](./solutions/). Starter code and tools: [`java/src/main/java/training/module01/`](../java/src/main/java/training/module01/).

Consumers, consumer groups and offsets are the next module: [Module 01-b Consumers](../01-b-consumers/). They are not in this one.

## A note on the numbers in these labs
Throughput and latency depend on your machine, so the labs ask you to compare **between runs on your own machine**, and they say which results are stable (ratios, error messages, batch sizes) and which are noisy (p99, CPU). Do a warm-up run before you measure.

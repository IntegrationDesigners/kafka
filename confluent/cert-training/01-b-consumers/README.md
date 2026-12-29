# Module 01-b: Consumers (consumer groups, offsets, rebalancing, delivery)

**Status:** ready. Theory, four labs (verified on the local 3-broker cluster), quiz and solutions are written. The Cloud track was not run on a real Cloud cluster.

**Goal:** know exactly how consumers read, coordinate and track progress across partitions, which settings trigger rebalances or duplicates, and how to debug lag, poison pills and commit trade-offs.

**Exam topics covered:** `group.id`, `group.instance.id` (static membership), `auto.offset.reset`, `enable.auto.commit`, manual sync/async commits, `max.poll.records`, `max.poll.interval.ms`, `session.timeout.ms`, `heartbeat.interval.ms`, partition assignors (range, round-robin, sticky, cooperative sticky), rebalance protocols (eager vs. cooperative incremental), `isolation.level` (`read_committed` vs. `read_uncommitted`), consumer lag and consumer metrics.

| Step | Level | File | Time |
|---|---|---|---|
| Read | - | [theory.md](./theory.md) | 30 min |
| Lab 01: consumer groups & partition assignment | 2 Gaps | [lab-01.md](./lab-01.md) | 25 min |
| Lab 02: offset management & duplicate/loss trade-offs | 1-3 | [lab-02.md](./lab-02.md) | 40 min |
| Lab 03: rebalance storms, `max.poll.interval.ms` & static membership | 3 Problem | [lab-03.md](./lab-03.md) | 45 min |
| Lab 04: poison pills, DLQ & `read_committed` isolation | 2 Gaps | [lab-04.md](./lab-04.md) | 35 min |
| Quiz | 5 | [quiz.md](./quiz.md) | 15 min |
| Cloud track | - | [cloud-track.md](./cloud-track.md) | 30 min |

Needs the environment from [`environment/setup.md`](../environment/setup.md) running, and [Module 01-a Producers](../01-a-producers/) (topics, and the transactional producer from its Lab 05).

Solutions: [`solutions/`](./solutions/). Starter code and tools: [`java/src/main/java/training/module01consumers/`](../java/src/main/java/training/module01consumers/).

## Theory outline (`theory.md`)
Keep the theory focused on CCDAK failure modes rather than API trivia:
- **Ownership & assignment:** partition-to-consumer math (idle consumers when `consumers > partitions`), assignor trade-offs (skew vs. co-partitioning), eager stop-the-world vs. cooperative incremental rebalancing.
- **Liveness vs. membership:** `heartbeat.interval.ms` + `session.timeout.ms` (broker/coordinator liveness) vs. `max.poll.interval.ms` (processing liveness), and why raising one blindly hides bugs.
- **Offsets & semantics:** `__consumer_offsets`, committed offset vs. position (`offset + 1` semantics), auto-commit races, `commitSync` vs. `commitAsync` + shutdown `commitSync`, `auto.offset.reset` (`earliest`/`latest`/`none` on first join or expired/invalid offset).
- **Transactions & lag:** how `isolation.level=read_committed` interacts with `last-stable-offset` (LSO) and aborted producer batches; reading `records-lag-max` and `fetch-rate` alongside CLI consumer group lag.

## Lab design notes
- **Lab 01 (assignment & static membership):** start 2 consumers on a 4-partition topic, add a 3rd, restart one with and without `group.instance.id`, and observe which partitions move.
- **Lab 02 (offsets & duplicates):** kill a consumer mid-batch under `enable.auto.commit=true` vs. manual commit after processing; verify duplicate counts on restart and `auto.offset.reset=none` failure behavior.
- **Lab 03 (rebalance & poll timeouts):** inject an artificial slow `poll()` loop exceeding `max.poll.interval.ms`; inspect coordinator eviction logs, then fix via batching/offloading or tuning rather than just shrinking `max.poll.records` blindly.
- **Lab 04 (poison pills & transactions):** publish malformed payloads and transactional aborts using the transactional producer from [Module 01-a Producers, Lab 05](../01-a-producers/lab-05.md); implement retry/DLQ routing without stalling partition progress and verify `read_committed` skips aborted records.

## A note on the numbers in these labs
Consumer lag, rebalance durations and poll timings depend on your machine, broker load and network jitter, so compare **between runs on your own machine**. Stable signals: rebalance reason codes, assignor diffs, duplicate/DLQ counts and `UnknownMemberId` / `RebalanceInProgress` errors. Noisy signals: exact millisecond poll variance, GC pauses and CPU spikes. Run a short warm-up before measuring.

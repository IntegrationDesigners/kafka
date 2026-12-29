# Quiz answers: Producers

1. **C.** Explicit `true` plus a conflicting setting is a `ConfigException` at creation (Lab 01, rows 2 and 3).
2. **B.** Not set plus a conflict: the client logs that idempotence is disabled and starts (Lab 01, row 10).
3. **B.** At most 5. Six fails when idempotence is explicit (row 7).
4. **C.** That timeout rule applies even with idempotence off (rows 5 and 8). The others only apply to the idempotent producer.
5. **B.** Without idempotence, a retried batch can land after a later one. Lab 03 reproduced this.
6. **B.** The error is retriable, so the producer retries until `delivery.timeout.ms` and then reports a timeout. A different exception appears only if retries run out first.
7. **B.** The record may already be in the leader's log, so a retry without idempotence can duplicate it.
8. **B.** At that rate the batch never reaches 256 KB, so it is sent when `linger.ms` expires.
9. **A.** It is compressed size divided by original size, so lower is better. It is a ratio, not a saving.
10. **B.** The producer compresses per batch, the broker keeps it (default `compression.type=producer`), and the consumer decompresses.

# Answers: Lab 01

Results from the Java client 3.6.1.

| # | Settings | Result |
|---|---|---|
| 1 | `enable.idempotence=true` | OK |
| 2 | true + `acks=0` | `ConfigException: Must set acks to all in order to use the idempotent producer` |
| 3 | true + `acks=1` | `ConfigException`, same message |
| 4 | true + `retries=0` | `ConfigException: Must set retries to non-zero when using the idempotent producer` |
| 5 | true + `delivery.timeout.ms=1000` | `ConfigException: delivery.timeout.ms should be equal to or larger than linger.ms + request.timeout.ms` |
| 6 | true + in-flight 5 | OK |
| 7 | true + in-flight 6 | `ConfigException: Must set max.in.flight.requests.per.connection to at most 5 to use the idempotent producer` |
| 8 | false + `delivery.timeout.ms=1000` | **Same** `ConfigException` as row 5 |
| 9 | false + `retries=3` + in-flight 5 | OK |
| 10 | not set + `acks=1` | OK. Log: `Idempotence will be disabled because acks is set to 1, not set to 'all'.` |
| 11 | not set + in-flight 6 | OK. Log (`WARN`): `Idempotence will be disabled because max.in.flight.requests.per.connection is set to 6, which is greater than 5. Please note that in v4.0.0 and onward, this will become an error.` |

## Questions
1. Rows 2, 3, 4, 5, 7, 8. The message names the rule: `acks` must be `all`, `retries` must be non-zero, in-flight at most 5, and `delivery.timeout.ms >= linger.ms + request.timeout.ms`.
2. `false`. The client turns it off and tells you in its log (the `enable.idempotence = false` line in the `ProducerConfig values:` dump, and the message above it). Nothing is thrown, which is why this is easy to miss in production.
3. The `delivery.timeout.ms` rule has nothing to do with idempotence. It applies to every producer.
4. If you wrote `enable.idempotence=true` yourself, the client assumes you need the guarantee and refuses to give you less. If you did not set it, you only get the default, and the client gives up the default when it conflicts with your other settings, rather than breaking your existing configuration.
5. Retries without idempotence can **duplicate** records, and with 5 requests in flight they can **reorder** them. See Lab 03.

## Exam takeaways
* `enable.idempotence=true` needs `acks=all`, `retries > 0`, and at most 5 in flight.
* Explicit true plus a conflict fails; unset plus a conflict silently disables.
* Which exact cases are errors changes between client versions. Read the log, do not assume.

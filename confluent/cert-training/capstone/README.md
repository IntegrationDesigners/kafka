# Capstone (Level 4, planned)

Build an end-to-end pipeline from acceptance criteria only (no steps):

1. A producer writes order events as Avro, keyed by customer.
2. A Connect sink writes them to a database or file.
3. A Kafka Streams app computes revenue per customer per hour.
4. The pipeline survives the loss of one broker without losing orders.
5. The consumer app commits offsets so that a restart neither loses nor duplicates results.

Deliverables: the code, the topic and config choices, and a short note explaining each durability decision.

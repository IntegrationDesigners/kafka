# Quiz: Fundamentals

Exam style: one correct answer unless it says "choose two". Answers are in [`solutions/quiz-answers.md`](./solutions/quiz-answers.md).

**1.** Two records with the same key are sent to a topic, and the partition count never changes. What is guaranteed?
- A. They are in the same partition and consumers read them in the order they were produced
- B. They are in the same partition but may be read in any order
- C. They may be in different partitions but are read in order
- D. Nothing, unless `acks=all`

**2.** A topic has 3 partitions. A consumer group has 5 consumers. How many consumers read data?
- A. 5
- B. 3   
- C. 1   
- D. 2

**3.** Which statement about offsets is true?
- A. Offsets are unique across the whole topic
- B. Offsets are unique within a partition
- C. Offsets are reused after a record is deleted
- D. Offsets are assigned by the producer

**4.** A topic has RF=3 and `min.insync.replicas=2`. Two brokers hosting replicas fail. A producer with `acks=all` sends a record. What happens?
- A. The write succeeds on the leader
- B. The producer gets a `NotEnoughReplicas` error
- C. The write is silently dropped
- D. A new replica is created on another broker

**5.** Same situation as question 4 but the producer uses `acks=1` and the surviving broker is the leader. What happens?
- A. The write is rejected
- B. The write succeeds
- C. The write blocks forever
- D. The producer switches to `acks=all`

**6.** What is the ISR?
- A. All replicas of a partition
- B. The replicas that are caught up with the leader, including the leader
- C. Only the follower replicas
- D. The replicas on the controller node

**7.** You add partitions to a topic that already holds keyed data. What is the main risk?
- A. Existing data is deleted
- B. Records with the same key may now go to a different partition than before
- C. Consumers must be restarted
- D. Replication factor changes

**8.** How do you delete a key from a compacted topic?
- A. Produce a record with that key and an empty string value
- B. Produce a record with that key and a `null` value
- C. Delete the partition
- D. Set `retention.ms=0`

**9.** What does `unclean.leader.election.enable=false` (the default) prevent?
- A. Electing a leader from outside the ISR
- B. Electing any new leader
- C. Producers from using `acks=0`
- D. Followers from fetching from the leader

**10.** A cluster has 3 brokers. Which replication factor can you set when creating a topic?
- A. 1, 2 or 3
- B. Only 3
- C. Any number, extra replicas stay offline
- D. 1 only

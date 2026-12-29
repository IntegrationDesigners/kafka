# Lab 02 (Levels 1-3): offsets, commits, duplicates and lost records

**Scenario:** a consumer writes each order to a database. It crashes in the middle of a batch. After the restart the finance team finds some orders booked twice, and in another run some orders missing. The only thing that differs between the runs is **when the offset is committed**.

**Goal:** run the same consumer with auto-commit, commit-after-processing and commit-before-processing, crash it at the same moment each time, and count duplicates and gaps. Then see what `auto.offset.reset` does for a new group and for an expired offset.
**Needs:** the 3-broker environment. **Rule:** this lab only kills client processes.

```powershell
$k = 'kafka-1:29092'
podman exec kafka-1 kafka-topics --bootstrap-server $k --create --topic offsets-demo --partitions 1 --replication-factor 3 --config min.insync.replicas=2
podman exec kafka-1 bash -c "seq 1 200 | kafka-console-producer --bootstrap-server $k --topic offsets-demo"
cd confluent/cert-training/java
mvn -q compile dependency:build-classpath "-Dmdep.outputFile=cp.txt"
$cp = "target/classes;" + (Get-Content cp.txt)
```

The topic now has 200 records (offsets 0 to 199) in one partition.

## Part A (Level 2): finish the tool

Open [`OffsetLab.java`](../java/src/main/java/training/module01consumers/OffsetLab.java). For every record it appends `partition-offset value` to `target/processed-<group>.log` (the stand-in for a database write) and sleeps 20 ms. It reads 50 records per poll. With `crashAfter` it calls `Runtime.halt()` after that many records: like `kill -9`, with no `close()` and no final commit.

Finish the three `TODO`s: `enable.auto.commit` (on only for mode `auto`), `commitSync()` **before** processing (mode `before`) and `commitSync()` **after** the batch (mode `after`). Recompile with `mvn -q compile`.

Usage: `java -cp $cp training.module01consumers.OffsetLab <group> <auto|after|before> <crashAfter|0> [earliest|latest|none] [topic]`

## Part B (Level 2): crash and restart

For each of the three modes, use a new group, crash after 120 records, look at the group, restart without a crash, and count. Run the commands for one mode at a time:

```powershell
$g = 'g-after'; $mode = 'after'      # then 'g-before' / 'before', and 'g-auto' / 'auto'
java -cp $cp training.module01consumers.OffsetLab $g $mode 120
podman exec kafka-1 kafka-consumer-groups --bootstrap-server $k --describe --group $g
java -cp $cp training.module01consumers.OffsetLab $g $mode 0
$l = Get-Content target\processed-$g.log
$offs = $l | ForEach-Object { [int](($_ -split ' ')[0] -split '-')[1] }
"lines=$($l.Count) duplicates=$($l.Count - ($l | Sort-Object -Unique).Count) missing=$((0..199 | Where-Object { $_ -notin $offs }).Count)"
```

**Predict first:** with a crash after 120 records and batches of 50, which offset is committed in `after` and in `before`, and how many duplicates or missing records do you expect?

**Questions B**
1. What does `CURRENT-OFFSET` mean in the `--describe` output after the crash? The last record processed was offset 119 in all three runs. Why is the committed value not 120 or 119?
2. Which mode gave duplicates, which gave missing records, and which delivery semantic is each? Which one would you use for booking payments, and what must the processing then be?
3. How many duplicates did `auto` give? Run it again with the crash after 70 or 170 records. Is the number the same every time? What bounds it?
4. The first restart can print nothing for several seconds. Why? (Look at `session.timeout.ms` in the tool.)
5. In production you commit after processing but do not want one commit round trip per batch to slow you down. Which `KafkaConsumer` method avoids waiting, which exception handling does it need, and why do you still call `commitSync()` once when shutting down?

## Part C (Level 2): `auto.offset.reset`

1. A group that has never committed anything, with each setting:
   ```powershell
   foreach ($r in 'earliest','latest','none') { "=== $r"; java -cp $cp training.module01consumers.OffsetLab "g-new-$r" after 0 $r }
   ```
2. A group whose committed offset no longer exists. This sets up a topic where records 0 to 99 are deleted while three groups are committed at offset 50:
   ```powershell
   podman exec kafka-1 kafka-topics --bootstrap-server $k --create --topic offsets-expire --partitions 1 --replication-factor 3 --config min.insync.replicas=2
   podman exec kafka-1 bash -c "seq 1 200 | kafka-console-producer --bootstrap-server $k --topic offsets-expire"
   foreach ($r in 'none','earliest','latest') {
     podman exec kafka-1 kafka-consumer-groups --bootstrap-server $k --group g-expire-$r --reset-offsets --topic offsets-expire --to-offset 50 --execute
   }
   podman exec kafka-1 bash -c "echo '{\`"partitions\`":[{\`"topic\`":\`"offsets-expire\`",\`"partition\`":0,\`"offset\`":100}],\`"version\`":1}' > /tmp/del.json && kafka-delete-records --bootstrap-server $k --offset-json-file /tmp/del.json"
   foreach ($r in 'none','earliest','latest') { "=== $r"; java -cp $cp training.module01consumers.OffsetLab "g-expire-$r" after 0 $r offsets-expire }
   ```
   (Deleting records stands in for retention removing old segments while a consumer was away.) Look at the first line of `target\processed-g-expire-*.log`.

**Questions C**
1. What did each setting do for the new group? Which exception does `none` throw, and when would you actually want it?
2. What did each setting do when the committed offset was out of range? Compare how many records each one skipped, and whether it told you.
3. Which setting is the safest default for a consumer that must not lose orders, and which for a dashboard that only wants fresh data?
4. Does `auto.offset.reset` apply when the group has a valid committed offset?

## Part D (Level 3): moving a group's offsets

With no consumers running in `g-after`:
```powershell
podman exec kafka-1 kafka-consumer-groups --bootstrap-server $k --group g-after --reset-offsets --topic offsets-demo --to-offset 180 --dry-run
podman exec kafka-1 kafka-consumer-groups --bootstrap-server $k --group g-after --reset-offsets --topic offsets-demo --to-offset 180 --execute
podman exec kafka-1 kafka-consumer-groups --bootstrap-server $k --describe --group g-after
podman exec kafka-1 kafka-consumer-groups --bootstrap-server $k --group g-after --reset-offsets --topic offsets-demo --to-offset 500 --dry-run
```

**Questions D**
1. How many records is `g-after` behind now, and what would a restarted consumer re-read?
2. What happens with `--to-offset 500`, which is past the end of the log? Is that safe to rely on?
3. What happens if you run `--execute` while a consumer of that group is running? (Try it with the tool from Part B in a second window if you like.)

Solution: [`solutions/lab-02.md`](./solutions/lab-02.md) and [`solutions/OffsetLab.java`](./solutions/OffsetLab.java).

## Clean up
```powershell
foreach ($g in 'g-after','g-before','g-auto','g-new-earliest','g-new-latest','g-new-none','g-expire-none','g-expire-earliest','g-expire-latest') {
  podman exec kafka-1 kafka-consumer-groups --bootstrap-server $k --delete --group $g
}
podman exec kafka-1 kafka-topics --bootstrap-server $k --delete --topic offsets-expire
```

## Check yourself
You can explain which of duplicates and loss each commit strategy risks, what the committed offset points at, and what each `auto.offset.reset` value does for a new group and for an offset that no longer exists.
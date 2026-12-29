package training.module01consumers;

import java.time.Duration;
import java.time.LocalTime;
import java.time.temporal.ChronoUnit;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import training.common.Config;

/**
 * Lab 03 solution: a consumer whose processing is slower than max.poll.interval.ms.
 *
 * Usage: SlowConsumer [group] [maxPollRecords] [processMs] [maxPollIntervalMs] [inline|offload]
 *   inline : process the batch in the polling thread (the usual way)
 *   offload: process in another thread, and keep calling poll() on a paused consumer meanwhile
 * Stops after 8 empty polls or 100 seconds.
 */
public class SlowConsumer {

    public static void main(String[] args) throws Exception {
        String group = args.length > 0 ? args[0] : "slow-app";
        String maxPollRecords = args.length > 1 ? args[1] : "10";
        long processMs = args.length > 2 ? Long.parseLong(args[2]) : 1500;
        String maxPollIntervalMs = args.length > 3 ? args[3] : "10000";
        String mode = args.length > 4 ? args[4] : "inline";

        Properties props = Config.load();
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());
        props.put("group.id", group);
        props.put("auto.offset.reset", "earliest");
        props.put("enable.auto.commit", "false");
        props.put("max.poll.records", maxPollRecords);
        props.put("max.poll.interval.ms", maxPollIntervalMs);
        props.put("session.timeout.ms", "6000");
        props.put("heartbeat.interval.ms", "2000");

        Set<String> distinct = new HashSet<>();
        int processed = 0;
        int commitFailures = 0;
        int emptyPolls = 0;
        long end = System.currentTimeMillis() + 100_000;
        System.out.printf("%s start: max.poll.records=%s processMs=%d max.poll.interval.ms=%s mode=%s%n",
                now(), maxPollRecords, processMs, maxPollIntervalMs, mode);

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of("slow-demo"), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> p) {
                    System.out.printf("%s REVOKED  %s%n", now(), p);
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> p) {
                    System.out.printf("%s ASSIGNED %s%n", now(), p);
                }

                @Override
                public void onPartitionsLost(Collection<TopicPartition> p) {
                    System.out.printf("%s LOST     %s%n", now(), p);
                }
            });

            while (emptyPolls < 8 && System.currentTimeMillis() < end) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                if (records.isEmpty()) {
                    emptyPolls++;
                    continue;
                }
                emptyPolls = 0;
                long t0 = System.currentTimeMillis();
                System.out.printf("%s batch of %d records from offset %d%n", now(), records.count(), records.iterator().next().offset());

                if (mode.equals("offload")) {
                    CompletableFuture<Void> work = CompletableFuture.runAsync(() -> sleep(processMs * records.count()));
                    consumer.pause(consumer.assignment()); // TODO 1: stop fetching, but stay in the group
                    while (!work.isDone()) {
                        consumer.poll(Duration.ofMillis(500)); // TODO 2: keeps max.poll.interval.ms from expiring; returns nothing while paused
                    }
                    consumer.resume(consumer.paused()); // TODO 3: start fetching again
                } else {
                    sleep(processMs * records.count());
                }
                for (ConsumerRecord<String, String> r : records) {
                    processed++;
                    distinct.add(r.partition() + "-" + r.offset());
                }

                try {
                    consumer.commitSync();
                    System.out.printf("%s committed after %d ms%n", now(), System.currentTimeMillis() - t0);
                } catch (CommitFailedException e) {
                    commitFailures++;
                    System.out.printf("%s COMMIT FAILED after %d ms: %s%n", now(), System.currentTimeMillis() - t0,
                            e.getMessage().substring(0, Math.min(90, e.getMessage().length())));
                }
            }
        }
        System.out.printf("%s done: processed=%d distinct=%d commitFailures=%d%n", now(), processed, distinct.size(), commitFailures);
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static String now() {
        return LocalTime.now().truncatedTo(ChronoUnit.MILLIS).toString();
    }
}
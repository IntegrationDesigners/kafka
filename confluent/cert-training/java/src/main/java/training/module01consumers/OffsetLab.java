package training.module01consumers;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import training.common.Config;

/**
 * Lab 02 starter: process records ("write them to a database") and commit offsets in three different ways.
 * Every processed record is appended to target/processed-GROUP.log, so you can count duplicates and gaps afterwards.
 *
 * Usage: OffsetLab [group] [auto|after|before] [crashAfter|0] [earliest|latest|none] [topic]
 *   auto  : enable.auto.commit=true (interval 1 s)
 *   after : commitSync() after the batch is processed   (at-least-once)
 *   before: commitSync() right after poll(), before processing (at-most-once)
 *   crashAfter: Runtime.halt() after that many processed records (like kill -9: no close(), no final commit)
 */
public class OffsetLab {

    public static void main(String[] args) throws Exception {
        String group = args.length > 0 ? args[0] : "offsets-app";
        String mode = args.length > 1 ? args[1] : "after";
        int crashAfter = args.length > 2 ? Integer.parseInt(args[2]) : 0;
        String reset = args.length > 3 ? args[3] : "earliest";
        String topic = args.length > 4 ? args[4] : "offsets-demo";
        Path log = Path.of("target", "processed-" + group + ".log");

        Properties props = Config.load();
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());
        props.put("group.id", group);
        props.put("auto.offset.reset", reset);
        props.put("max.poll.records", "50");
        props.put("auto.commit.interval.ms", "1000");
        props.put("session.timeout.ms", "6000"); // a crashed consumer is evicted after 6 s instead of 45 s
        props.put("heartbeat.interval.ms", "2000");
        // TODO 1: set enable.auto.commit so that only mode "auto" lets the consumer commit by itself

        int processed = 0;
        int emptyPolls = 0;
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            while (emptyPolls < 10) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                emptyPolls = records.isEmpty() ? emptyPolls + 1 : 0;

                if (mode.equals("before") && !records.isEmpty()) {
                    // TODO 2: commit now, BEFORE the records are processed (at-most-once)
                }

                for (ConsumerRecord<String, String> r : records) {
                    Files.writeString(log, r.partition() + "-" + r.offset() + " " + r.value() + System.lineSeparator(),
                            StandardOpenOption.CREATE, StandardOpenOption.APPEND);
                    Thread.sleep(20); // pretend this is a database write
                    processed++;
                    if (crashAfter > 0 && processed == crashAfter) {
                        System.out.printf("CRASH after %d records (last offset %d)%n", processed, r.offset());
                        Runtime.getRuntime().halt(1);
                    }
                }

                if (mode.equals("after") && !records.isEmpty()) {
                    // TODO 3: commit now, AFTER the whole batch is processed (at-least-once)
                }
            }
        }
        System.out.printf("Done: processed %d records in this run%n", processed);
    }
}
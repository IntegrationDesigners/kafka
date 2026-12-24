package training.module01;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import training.common.Config;

/**
 * Lab 03 tool: reads the topic from the beginning and checks that, for every order, the statuses
 * arrive in lifecycle order (CREATED, PAID, PREPARING, READY) and exactly once.
 *
 * Usage: OrderStatusChecker [topic]
 */
public class OrderStatusChecker {

    public static void main(String[] args) throws Exception {
        String topic = args.length > 0 ? args[0] : "order-status";
        List<String> lifecycle = List.of(OrderStatusProducer.STATUSES);

        Properties props = Config.load();
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());
        props.put("group.id", "order-status-checker-" + UUID.randomUUID());
        props.put("auto.offset.reset", "earliest");
        props.put("enable.auto.commit", "false");

        Map<String, Integer> lastStatus = new HashMap<>();
        long records = 0;
        long outOfOrder = 0;
        long duplicates = 0;

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            List<TopicPartition> partitions = consumer.partitionsFor(topic).stream()
                    .map(p -> new TopicPartition(topic, p.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);

            while (partitions.stream().anyMatch(tp -> consumer.position(tp) < end.get(tp))) {
                ConsumerRecords<String, String> batch = consumer.poll(Duration.ofSeconds(1));
                for (ConsumerRecord<String, String> r : batch) {
                    records++;
                    int index = lifecycle.indexOf(r.value());
                    int previous = lastStatus.getOrDefault(r.key(), -1);
                    if (index == previous) {
                        duplicates++;
                    } else if (index < previous) {
                        outOfOrder++;
                        if (outOfOrder <= 5) {
                            System.out.printf("OUT OF ORDER: %s got %s after %s (offset %d)%n",
                                    r.key(), r.value(), lifecycle.get(previous), r.offset());
                        }
                    }
                    lastStatus.merge(r.key(), index, Math::max);
                }
            }
        }
        System.out.printf("records=%d orders=%d outOfOrder=%d duplicates=%d%n",
                records, lastStatus.size(), outOfOrder, duplicates);
    }
}

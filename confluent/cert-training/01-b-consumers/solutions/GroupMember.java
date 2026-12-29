package training.module01consumers;

import java.time.Duration;
import java.time.LocalTime;
import java.time.temporal.ChronoUnit;
import java.util.Collection;
import java.util.List;
import java.util.Properties;
import java.util.TreeMap;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.RangeAssignor;
import org.apache.kafka.clients.consumer.RoundRobinAssignor;
import org.apache.kafka.clients.consumer.StickyAssignor;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import training.common.Config;

/**
 * Lab 01 solution: join a consumer group and print every assignment change.
 *
 * Usage: GroupMember [topic] [group] [range|roundrobin|sticky|cooperative] [groupInstanceId|-]
 */
public class GroupMember {

    public static void main(String[] args) throws Exception {
        String topic = args.length > 0 ? args[0] : "groups-demo";
        String group = args.length > 1 ? args[1] : "groups-demo-app";
        String assignor = args.length > 2 ? args[2] : "range";
        String instanceId = args.length > 3 && !args[3].equals("-") ? args[3] : null;

        Properties props = Config.load();
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());
        props.put("group.id", group);
        props.put("auto.offset.reset", "earliest");
        props.put("partition.assignment.strategy", switch (assignor) { // TODO 1
            case "range" -> RangeAssignor.class.getName();
            case "roundrobin" -> RoundRobinAssignor.class.getName();
            case "sticky" -> StickyAssignor.class.getName();
            case "cooperative" -> CooperativeStickyAssignor.class.getName();
            default -> throw new IllegalArgumentException("unknown assignor " + assignor);
        });
        if (instanceId != null) {
            props.put("group.instance.id", instanceId); // TODO 2: static membership
        }
        props.put("session.timeout.ms", "30000"); // gives you time to restart a static member

        System.out.printf("%s starting: group=%s assignor=%s instanceId=%s%n", now(), group, assignor, instanceId);

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic), new ConsumerRebalanceListener() { // TODO 3
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    System.out.printf("%s REVOKED  %s%n", now(), sorted(partitions));
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    System.out.printf("%s ASSIGNED %s%n", now(), sorted(partitions));
                }

                @Override
                public void onPartitionsLost(Collection<TopicPartition> partitions) {
                    System.out.printf("%s LOST     %s%n", now(), sorted(partitions));
                }
            });

            Map<Integer, Long> seen = new TreeMap<>();
            long nextReport = System.currentTimeMillis() + 5_000;
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> r : records) {
                    seen.merge(r.partition(), 1L, Long::sum);
                }
                if (System.currentTimeMillis() >= nextReport) {
                    System.out.printf("%s owns %s, records read per partition %s%n", now(), sorted(consumer.assignment()), seen);
                    nextReport += 5_000;
                }
            }
        }
    }

    private static String now() {
        return LocalTime.now().truncatedTo(ChronoUnit.MILLIS).toString();
    }

    private static List<Integer> sorted(Collection<TopicPartition> partitions) {
        return partitions.stream().map(TopicPartition::partition).sorted().toList();
    }
}
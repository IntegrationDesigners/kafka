package training.module02;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import training.common.Config;

/**
 * Lab 01 starter: consume Order records written with the Confluent Avro serializer.
 *
 * Usage: AvroOrderConsumer [group] [topic]
 * Stops after 5 empty polls. The record is a GenericRecord: it carries the schema it was WRITTEN with.
 */
public class AvroOrderConsumer {

    public static void main(String[] args) throws Exception {
        String group = args.length > 0 ? args[0] : "orders-avro-reader";
        String topic = args.length > 1 ? args[1] : "orders-avro";

        Properties props = Config.loadWithRegistry();
        props.put("key.deserializer", StringDeserializer.class.getName());
        // TODO 1: set value.deserializer to io.confluent.kafka.serializers.KafkaAvroDeserializer
        props.put("group.id", group);
        props.put("auto.offset.reset", "earliest");

        int count = 0;
        int emptyPolls = 0;
        try (KafkaConsumer<String, GenericRecord> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            while (emptyPolls < 5) {
                ConsumerRecords<String, GenericRecord> records = consumer.poll(Duration.ofSeconds(1));
                emptyPolls = records.isEmpty() ? emptyPolls + 1 : 0;
                for (ConsumerRecord<String, GenericRecord> r : records) {
                    GenericRecord order = r.value();
                    // TODO 2: print partition, offset, the NAMES of the fields of order.getSchema() and the record itself
                    count++;
                }
            }
        }
        System.out.printf("done: %d records%n", count);
    }
}

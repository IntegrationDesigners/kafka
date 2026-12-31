package training.module02;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import training.common.Config;

/**
 * Lab 01 starter: read the RAW bytes of a record written by the Avro serializer and decode the wire format.
 *
 * Usage: WireFormatDump [topic] [maxRecords]
 * No group, no commits: it assigns every partition and reads from the beginning.
 */
public class WireFormatDump {

    public static void main(String[] args) throws Exception {
        String topic = args.length > 0 ? args[0] : "orders-avro";
        int max = args.length > 1 ? Integer.parseInt(args[1]) : 10;

        Properties props = Config.load();
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", ByteArrayDeserializer.class.getName());

        int shown = 0;
        int emptyPolls = 0;
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(props)) {
            List<TopicPartition> partitions = consumer.partitionsFor(topic).stream()
                    .map(p -> new TopicPartition(topic, p.partition()))
                    .toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            while (shown < max && emptyPolls < 3) {
                ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofSeconds(1));
                emptyPolls = records.isEmpty() ? emptyPolls + 1 : 0;
                for (ConsumerRecord<String, byte[]> r : records) {
                    if (shown++ >= max) {
                        break;
                    }
                    byte[] value = r.value();
                    ByteBuffer buffer = ByteBuffer.wrap(value);
                    // TODO: read the magic byte (1 byte), then the schema ID (a 4-byte int); the rest is the Avro payload
                    int magic = -1;
                    int schemaId = -1;
                    int payloadLength = -1;
                    System.out.printf("p%d @%d key=%s total=%d bytes magic=%d schemaId=%d payload=%d bytes%n",
                            r.partition(), r.offset(), r.key(), value.length, magic, schemaId, payloadLength);
                    System.out.println("   first bytes: " + HexFormat.ofDelimiter(" ").formatHex(value, 0, Math.min(16, value.length)));
                }
            }
        }
    }
}

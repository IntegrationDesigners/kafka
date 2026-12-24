package training.module00;

import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import training.common.Config;

/** Lab 02 solution. Same key -> same partition; offsets grow per partition, not per topic. */
public class PartitionDemo {

    public static void main(String[] args) throws Exception {
        String topic = args.length > 0 ? args[0] : "orders";
        String[] customers = {"alice", "bob", "carol"};

        Properties props = Config.load();
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < 9; i++) {
                String key = customers[i % 3];
                ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, "order-" + i);

                RecordMetadata metadata = producer.send(record).get();

                System.out.printf("key=%s -> partition=%d offset=%d%n", key, metadata.partition(), metadata.offset());
            }
        }
    }
}

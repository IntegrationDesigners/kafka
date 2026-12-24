package training.module00;

import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import training.common.Config;

/** Lab 02 starter: see which partition and offset each record lands on. */
public class PartitionDemo {

    public static void main(String[] args) throws Exception {
        String topic = args.length > 0 ? args[0] : "orders";
        String[] customers = {"alice", "bob", "carol"};

        Properties props = Config.load();
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < 9; i++) {
                // TODO 1: use customers[i % 3] as the key so one customer always lands in the same partition
                String key = null;
                ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, "order-" + i);

                // TODO 2: send the record and block until the broker acknowledges it (hint: send() returns a Future)
                RecordMetadata metadata = null;

                if (metadata == null) {
                    System.out.printf("key=%s -> not sent yet (finish the TODOs)%n", key);
                } else {
                    System.out.printf("key=%s -> partition=%d offset=%d%n", key, metadata.partition(), metadata.offset());
                }
            }
        }
    }
}

package training.module02;

import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.subject.RecordNameStrategy;
import io.confluent.kafka.serializers.subject.TopicRecordNameStrategy;
import java.util.Properties;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.StringSerializer;
import training.common.Config;

/**
 * Lab 01 solution: produce Order records with the Confluent Avro serializer.
 *
 * Usage: AvroOrderProducer [topic] [schemaName] [count] [topic|record|topicrecord] [autoRegister]
 *   schemaName   : a file in src/main/resources/avro, without .avsc (default order-v1)
 *   naming       : how the subject is named (default topic, which gives <topic>-value)
 *   autoRegister : true or false, the value of auto.register.schemas (default true)
 */
public class AvroOrderProducer {

    public static void main(String[] args) throws Exception {
        String topic = args.length > 0 ? args[0] : "orders-avro";
        String schemaName = args.length > 1 ? args[1] : "order-v1";
        int count = args.length > 2 ? Integer.parseInt(args[2]) : 5;
        String naming = args.length > 3 ? args[3] : "topic";
        String autoRegister = args.length > 4 ? args[4] : "true";

        Schema schema = AvroFiles.load(schemaName);

        Properties props = Config.loadWithRegistry();
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", KafkaAvroSerializer.class.getName());
        if (naming.equals("record")) {
            props.put("value.subject.name.strategy", RecordNameStrategy.class.getName());
        } else if (naming.equals("topicrecord")) {
            props.put("value.subject.name.strategy", TopicRecordNameStrategy.class.getName());
        }
        props.put("auto.register.schemas", autoRegister);
        props.put("acks", "all");

        try (KafkaProducer<String, GenericRecord> producer = new KafkaProducer<>(props)) {
            for (int i = 1; i <= count; i++) {
                GenericRecord order = new GenericData.Record(schema);
                order.put("orderId", "o-" + i);
                if (schema.getField("customer") != null) {
                    order.put("customer", "customer-" + i);
                }
                order.put("amount", 10.0 * i);
                if (schema.getField("currency") != null) {
                    order.put("currency", "USD");
                }
                RecordMetadata meta = producer.send(new ProducerRecord<>(topic, "o-" + i, order)).get();
                System.out.printf("sent %s to %s-%d @%d%n", order, meta.topic(), meta.partition(), meta.offset());
            }
        } catch (SerializationException e) {
            Throwable root = e;
            while (root.getCause() != null) {
                root = root.getCause();
            }
            System.out.println("REJECTED by the serializer: " + root.getMessage());
            System.exit(1);
        }
    }
}

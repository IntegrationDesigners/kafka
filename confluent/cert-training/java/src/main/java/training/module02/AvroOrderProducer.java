package training.module02;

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
 * Lab 01 starter: produce Order records with the Confluent Avro serializer.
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
        // TODO 1: set value.serializer to the Confluent Avro serializer: io.confluent.kafka.serializers.KafkaAvroSerializer
        // TODO 2: when `naming` is "record" or "topicrecord", set value.subject.name.strategy to
        //         io.confluent.kafka.serializers.subject.RecordNameStrategy or ...TopicRecordNameStrategy
        //         (the default is TopicNameStrategy, so leave it alone for "topic")
        props.put("auto.register.schemas", autoRegister);
        props.put("acks", "all");

        try (KafkaProducer<String, GenericRecord> producer = new KafkaProducer<>(props)) {
            for (int i = 1; i <= count; i++) {
                GenericRecord order = new GenericData.Record(schema);
                order.put("orderId", "o-" + i);
                // TODO 3: put "customer" and "amount", and "currency" only if the schema has that field
                //         (schema.getField("currency") != null). Not every schema file has every field.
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

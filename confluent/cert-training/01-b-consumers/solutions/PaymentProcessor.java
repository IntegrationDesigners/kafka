package training.module01consumers;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.RecordDeserializationException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import training.common.Config;

/**
 * Lab 04 solution: consume payments-json, which contains poison pills (not valid JSON).
 *
 * Usage: PaymentProcessor [group] [strict|skip|dlq]
 *   strict: deserialize inside the consumer, do nothing special when it fails
 *   skip  : deserialize inside the consumer, catch the exception and seek past the bad record
 *   dlq   : read plain strings, validate in the application, send bad records to payments-dlq
 */
public class PaymentProcessor {

    /** Deserializer that fails on anything that does not look like a payment (a stand-in for a real JSON or Avro one). */
    public static class StrictDeserializer implements Deserializer<String> {
        @Override
        public String deserialize(String topic, byte[] data) {
            String value = new String(data, java.nio.charset.StandardCharsets.UTF_8);
            if (!isValid(value)) {
                throw new SerializationException("Not a valid payment: " + value);
            }
            return value;
        }
    }

    static boolean isValid(String value) {
        return value.startsWith("{") && value.endsWith("}") && value.contains("\"orderId\"");
    }

    public static void main(String[] args) throws Exception {
        String group = args.length > 0 ? args[0] : "payments-app";
        String mode = args.length > 1 ? args[1] : "strict";
        String topic = "payments-json";
        String dlqTopic = "payments-dlq";

        Properties props = Config.load();
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", mode.equals("dlq") ? StringDeserializer.class.getName() : StrictDeserializer.class.getName());
        props.put("group.id", group);
        props.put("auto.offset.reset", "earliest");
        props.put("enable.auto.commit", "false");
        props.put("session.timeout.ms", "6000");
        props.put("heartbeat.interval.ms", "2000");

        Properties dlqProps = Config.load();
        dlqProps.put("key.serializer", StringSerializer.class.getName());
        dlqProps.put("value.serializer", StringSerializer.class.getName());
        dlqProps.put("acks", "all");

        int ok = 0;
        int dead = 0;
        int attempts = 0;
        int emptyPolls = 0;
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
                KafkaProducer<String, String> dlq = new KafkaProducer<>(dlqProps)) {
            consumer.subscribe(List.of(topic));
            while (emptyPolls < 5) {
                ConsumerRecords<String, String> records;
                try {
                    records = consumer.poll(Duration.ofSeconds(1));
                } catch (RecordDeserializationException e) {
                    System.out.printf("POISON PILL at %s offset %d: %s%n", e.topicPartition(), e.offset(), e.getMessage());
                    if (mode.equals("skip")) {
                        consumer.seek(e.topicPartition(), e.offset() + 1); // TODO 1: step over the bad record
                        dead++;
                        continue;
                    }
                    if (++attempts >= 3) {
                        System.out.println("STUCK: poll() throws at the same offset every time. Giving up.");
                        break;
                    }
                    continue;
                }
                emptyPolls = records.isEmpty() ? emptyPolls + 1 : 0;

                for (ConsumerRecord<String, String> r : records) {
                    if (mode.equals("dlq") && !isValid(r.value())) {
                        ProducerRecord<String, String> bad = new ProducerRecord<>(dlqTopic, r.key(), r.value()); // TODO 2
                        bad.headers().add("x-original-topic", r.topic().getBytes());
                        bad.headers().add("x-original-partition", String.valueOf(r.partition()).getBytes());
                        bad.headers().add("x-original-offset", String.valueOf(r.offset()).getBytes());
                        bad.headers().add("x-error", "not valid JSON".getBytes());
                        dlq.send(bad).get(); // wait for the broker BEFORE committing
                        dead++;
                    } else {
                        System.out.printf("OK  offset %d %s%n", r.offset(), r.value());
                        ok++;
                    }
                }
                if (!records.isEmpty()) {
                    consumer.commitSync();
                }
            }
        }
        System.out.printf("done: ok=%d bad=%d%n", ok, dead);
    }
}
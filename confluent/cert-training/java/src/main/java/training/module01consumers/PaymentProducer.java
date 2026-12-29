package training.module01consumers;

import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import training.common.Config;

/**
 * Lab 04 tool: sends 10 payments to payments-json. Payments 3, 6 and 9 are poison pills (not valid JSON).
 *
 * Usage: PaymentProducer [topic]
 */
public class PaymentProducer {

    public static void main(String[] args) throws Exception {
        String topic = args.length > 0 ? args[0] : "payments-json";
        Properties props = Config.load();
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        props.put("acks", "all");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 1; i <= 10; i++) {
                String value = switch (i) {
                    case 3 -> "garbage-3";
                    case 6 -> "{\"orderId\":\"p-6\",\"amount\":";
                    case 9 -> "<payment><id>p-9</id></payment>";
                    default -> "{\"orderId\":\"p-" + i + "\",\"amount\":" + (i * 1.5) + "}";
                };
                producer.send(new ProducerRecord<>(topic, "p-" + i, value)).get();
            }
            System.out.println("Sent 10 payments to " + topic + " (3, 6 and 9 are poison pills)");
        }
    }
}
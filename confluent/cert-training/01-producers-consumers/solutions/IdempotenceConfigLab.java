package training.module01;

import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.serialization.StringSerializer;
import training.common.Config;

/**
 * Lab 01 solution: which producer configs does the client reject, and which does it adjust silently?
 *
 * Constructing a KafkaProducer validates its config. No message is sent, so no topic is needed.
 */
public class IdempotenceConfigLab {

    public static void main(String[] args) throws Exception {
        // enable.idempotence=true: explicit, so conflicting settings are rejected
        tryConfig("idempotence=true", "enable.idempotence", "true");
        tryConfig("idempotence=true + acks=0", "enable.idempotence", "true", "acks", "0");
        tryConfig("idempotence=true + acks=1", "enable.idempotence", "true", "acks", "1");
        tryConfig("idempotence=true + retries=0", "enable.idempotence", "true", "retries", "0");
        tryConfig("idempotence=true + delivery.timeout.ms=1000", "enable.idempotence", "true", "delivery.timeout.ms", "1000");
        tryConfig("idempotence=true + max.in.flight=5", "enable.idempotence", "true",
                "max.in.flight.requests.per.connection", "5");
        tryConfig("idempotence=true + max.in.flight=6", "enable.idempotence", "true",
                "max.in.flight.requests.per.connection", "6");

        // enable.idempotence=false: nothing about idempotence is validated
        tryConfig("idempotence=false + delivery.timeout.ms=1000", "enable.idempotence", "false",
                "delivery.timeout.ms", "1000");
        tryConfig("idempotence=false + retries=3 + max.in.flight=5", "enable.idempotence", "false",
                "retries", "3", "max.in.flight.requests.per.connection", "5");

        // enable.idempotence NOT set: the producer quietly turns idempotence off instead of failing
        tryConfig("idempotence unset + acks=1", "acks", "1");
        tryConfig("idempotence unset + max.in.flight=6", "max.in.flight.requests.per.connection", "6");    }

    /** Builds a producer with the given extra settings and prints OK or the exception that was thrown. */
    static void tryConfig(String name, String... keyValues) throws Exception {
        Properties props = Config.load();
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        for (int i = 0; i < keyValues.length; i += 2) {
            props.put(keyValues[i], keyValues[i + 1]);
        }
        try (KafkaProducer<String, String> ignored = new KafkaProducer<>(props)) {
            System.out.printf("OK    %s%n", name);
        } catch (Exception e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            System.out.printf("FAIL  %s -> %s: %s%n", name, cause.getClass().getSimpleName(), cause.getMessage());
        }
    }
}

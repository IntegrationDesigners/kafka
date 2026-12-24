package training.module01;

import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.serialization.StringSerializer;
import training.common.Config;

/**
 * Lab 01 starter: which producer configs does the client reject, and which does it adjust silently?
 *
 * Constructing a KafkaProducer validates its config. No message is sent, so no topic is needed.
 */
public class IdempotenceConfigLab {

    public static void main(String[] args) throws Exception {
        // Baseline and the first conflict. Predict the result of each case in lab-01.md BEFORE you run.
        tryConfig("idempotence=true", "enable.idempotence", "true");
        tryConfig("idempotence=true + acks=0", "enable.idempotence", "true", "acks", "0");

        // TODO 1: add the cases from the table in lab-01.md (retries=0, delivery.timeout.ms=1000,
        //         max.in.flight 5 and 6, idempotence=false + retries=3 + max.in.flight=5).
        // TODO 2: add the cases where enable.idempotence is NOT set at all (acks=1, then max.in.flight=6).
        //         Does the producer reject these too? Check the log for a message about idempotence.
    }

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

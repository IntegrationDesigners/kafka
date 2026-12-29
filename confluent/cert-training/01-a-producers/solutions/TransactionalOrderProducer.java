package training.module01;

import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.OutOfOrderSequenceException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.serialization.StringSerializer;
import training.common.Config;

/**
 * Lab 05 solution: write an order AND its payment to two topics as ONE atomic unit.
 *
 * Usage: TransactionalOrderProducer [transactionalId] [commit|abort|hold] [ordersTopic] [paymentsTopic] [acks]
 *   commit: send both records, then commit
 *   abort : send both records, then abort (simulates "the payment service failed")
 *   hold  : send both records, then wait 30 s WITHOUT finishing (an open transaction)
 */
public class TransactionalOrderProducer {

    public static void main(String[] args) throws Exception {
        String transactionalId = args.length > 0 ? args[0] : "order-service-1";
        String mode = args.length > 1 ? args[1] : "commit";
        String ordersTopic = args.length > 2 ? args[2] : "orders-tx";
        String paymentsTopic = args.length > 3 ? args[3] : "payments-tx";
        String acks = args.length > 4 ? args[4] : "all";

        Properties props = Config.load();
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        props.put("acks", acks);
        props.put("transactional.id", transactionalId); // TODO 1: also turns idempotence on

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            producer.initTransactions(); // TODO 2: fences older producers with the same id, aborts their open transaction

            try {
                producer.beginTransaction(); // TODO 3

                String orderId = "order-" + System.currentTimeMillis();
                producer.send(new ProducerRecord<>(ordersTopic, orderId, "CREATED")).get();
                producer.send(new ProducerRecord<>(paymentsTopic, orderId, "PAID 4.50 EUR")).get();
                System.out.printf("Sent %s to %s and %s%n", orderId, ordersTopic, paymentsTopic);

                if (mode.equals("hold")) {
                    System.out.println("Holding the transaction open for 30 seconds...");
                    Thread.sleep(30_000);
                }

                if (mode.equals("abort")) { // TODO 4
                    producer.abortTransaction();
                    System.out.println("Transaction ABORTED");
                } else {
                    producer.commitTransaction();
                    System.out.println("Transaction COMMITTED");
                }
            } catch (ProducerFencedException | OutOfOrderSequenceException | AuthorizationException e) {
                // Fatal: this producer can never be used again. Close it (the try-with-resources does) and give up.
                System.out.printf("FATAL, producer must be closed: %s: %s%n", e.getClass().getSimpleName(), e.getMessage());
            } catch (KafkaException e) {
                // Anything else: the transaction can be aborted and tried again with the same producer.
                System.out.printf("Aborting after %s: %s%n", e.getClass().getSimpleName(), e.getMessage());
                producer.abortTransaction();
            }
        }
    }
}

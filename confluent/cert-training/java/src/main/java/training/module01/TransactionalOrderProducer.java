package training.module01;

import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import training.common.Config;

/**
 * Lab 05 starter: write an order AND its payment to two topics as ONE atomic unit.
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
        // TODO 1: make this producer transactional by giving it a transactional.id (use the transactionalId variable)

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            // TODO 2: register the transactional.id with the transaction coordinator (once, before the first transaction)

            // TODO 3: start a transaction

            String orderId = "order-" + System.currentTimeMillis();
            producer.send(new ProducerRecord<>(ordersTopic, orderId, "CREATED")).get();
            producer.send(new ProducerRecord<>(paymentsTopic, orderId, "PAID 4.50 EUR")).get();
            System.out.printf("Sent %s to %s and %s%n", orderId, ordersTopic, paymentsTopic);

            if (mode.equals("hold")) {
                System.out.println("Holding the transaction open for 30 seconds...");
                Thread.sleep(30_000);
            }

            // TODO 4: finish the transaction: abort when mode is "abort", commit otherwise.
            //         Think about which exceptions mean "close the producer" and which mean "abort and retry".
            System.out.printf("mode=%s: nothing was committed or aborted (finish the TODOs)%n", mode);
        }
    }
}

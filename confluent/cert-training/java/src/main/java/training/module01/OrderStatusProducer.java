package training.module01;

import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import training.common.Config;

/**
 * Lab 03 tool: sends the four statuses of every order in lifecycle order, keyed by orderId.
 * Use a ONE-partition topic, so every record shares one leader connection and one ordering.
 *
 * Usage: OrderStatusProducer [topic] [idempotence true|false] [orders] [ordersPerSecond] [maxInFlight]
 */
public class OrderStatusProducer {

    static final String[] STATUSES = {"CREATED", "PAID", "PREPARING", "READY"};

    public static void main(String[] args) throws Exception {
        String topic = args.length > 0 ? args[0] : "order-status";
        String idempotence = args.length > 1 ? args[1] : "false";
        int orders = args.length > 2 ? Integer.parseInt(args[2]) : 40_000;
        int ordersPerSecond = args.length > 3 ? Integer.parseInt(args[3]) : 1_000;
        String maxInFlight = args.length > 4 ? args[4] : "5";

        Properties props = Config.load();
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        props.put("enable.idempotence", idempotence);
        props.put("max.in.flight.requests.per.connection", maxInFlight);
        props.put("acks", "all");
        props.put("linger.ms", "0"); // many small batches: more batches in flight, more chances to reorder
        props.put("batch.size", "1024");

        AtomicLong failed = new AtomicLong();
        System.out.printf("Sending %d orders (%d records) with idempotence=%s, max.in.flight=%s%n",
                orders, orders * STATUSES.length, idempotence, maxInFlight);
        System.out.println("Stop the partition leader now (see lab-03.md) while this runs.");

        long intervalNanos = 1_000_000_000L / ordersPerSecond;
        long next = System.nanoTime();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < orders; i++) {
                String orderId = "order-" + i;
                for (String status : STATUSES) {
                    producer.send(new ProducerRecord<>(topic, orderId, status), (metadata, e) -> {
                        if (e != null) {
                            failed.incrementAndGet();
                        }
                    });
                }
                next += intervalNanos;
                while (System.nanoTime() < next) {
                    LockSupport.parkNanos(20_000);
                }
            }
            producer.flush();
        }
        System.out.printf("Done. Records that failed for good: %d%n", failed.get());
    }
}

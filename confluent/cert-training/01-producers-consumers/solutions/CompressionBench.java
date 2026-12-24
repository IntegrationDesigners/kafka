package training.module01;

import com.sun.management.OperatingSystemMXBean;
import java.lang.management.ManagementFactory;
import java.util.List;
import java.util.Map;
import java.util.Locale;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.serialization.StringSerializer;
import training.common.Config;

/**
 * Lab 04 solution: send the same 25,000 JSON orders with every compression.type and compare the cost.
 *
 * Usage: CompressionBench [topic] [orders] [rounds]
 * Each codec sends the {@code orders} payloads {@code rounds} times, so a run lasts long enough to measure CPU.
 */
public class CompressionBench {

    static final String[] CODECS = {"none", "lz4", "snappy", "zstd", "gzip"};
    static int rounds = 10;

    public static void main(String[] args) throws Exception {
        String topic = args.length > 0 ? args[0] : "orders-compression";
        int count = args.length > 1 ? Integer.parseInt(args[1]) : 25_000;
        rounds = args.length > 2 ? Integer.parseInt(args[2]) : 10;
        List<String> payloads = OrderPayloads.generate(count, 42);

        System.out.printf(Locale.ROOT, "Payload: %d orders x %d rounds, average %d bytes of JSON%n", count, rounds,
                payloads.stream().mapToInt(String::length).sum() / count);

        System.out.printf(Locale.ROOT, "%-8s %10s %12s %10s %14s %12s%n",
                "codec", "elapsed ms", "cpu ms", "avg lat ms", "bytes sent", "ratio");
        for (String codec : CODECS) {
            // Warm-up per codec: loads its native library and lets the JIT compile it. Not printed.
            run(topic, codec, payloads.subList(0, 5_000), false);
            run(topic, codec, payloads, true);
        }
    }

    static void run(String topic, String codec, List<String> payloads, boolean print) throws Exception {
        Properties props = Config.load();
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        props.put("compression.type", codec);
        props.put("acks", "all");
        props.put("linger.ms", "20"); // compression works per batch: give it a batch to work on
        props.put("batch.size", "65536");

        OperatingSystemMXBean os = (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
        AtomicLong latencyNanos = new AtomicLong();

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            long cpuBefore = os.getProcessCpuTime();
            long start = System.nanoTime();
            for (int round = 0; round < rounds; round++) {
                for (String payload : payloads) {
                    long sentAt = System.nanoTime();
                    producer.send(new ProducerRecord<>(topic, payload), (metadata, e) -> {
                        if (e != null) {
                            e.printStackTrace();
                        }
                        latencyNanos.addAndGet(System.nanoTime() - sentAt);
                    });
                }
            }
            producer.flush();
            long elapsedMs = (System.nanoTime() - start) / 1_000_000;
            long cpuMs = (os.getProcessCpuTime() - cpuBefore) / 1_000_000;

            double bytesSent = metric(producer, "outgoing-byte-total");
            double ratio = metric(producer, "compression-rate-avg");
            if (!print) {
                return;
            }
            System.out.printf(Locale.ROOT, "%-8s %10d %12d %10.1f %14.0f %12.3f%n", codec, elapsedMs, cpuMs,
                    latencyNanos.get() / 1e6 / ((double) payloads.size() * rounds), bytesSent, ratio);
        }
    }

    /** Reads one producer metric by name. */
    static double metric(KafkaProducer<?, ?> producer, String name) {
        for (Map.Entry<MetricName, ? extends Metric> entry : producer.metrics().entrySet()) {
            MetricName metricName = entry.getKey();
            if (metricName.name().equals(name) && metricName.group().equals("producer-metrics")) {
                return ((Number) entry.getValue().metricValue()).doubleValue();
            }
        }
        return Double.NaN;
    }
}
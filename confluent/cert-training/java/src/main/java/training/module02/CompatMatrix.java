package training.module02;

import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;
import training.common.Config;

/**
 * Lab 03 tool: test a list of schema changes against the registry under every compatibility mode.
 *
 * For each mode it uses a subject compat-matrix-<mode>, registers two versions of an Order schema (v1, then v2,
 * which drops the field "coupon"), sets the mode, and asks the registry whether each candidate would be accepted
 * as version 3. Candidates are never registered. It is safe to run again.
 *
 * Usage: CompatMatrix [verbose]     (verbose also prints the registry's reasons for every FAIL)
 */
public class CompatMatrix {

    static final String ORDER_ID = "{\"name\":\"orderId\",\"type\":\"string\"}";
    static final String QUANTITY = "{\"name\":\"quantity\",\"type\":\"int\"}";
    static final String AMOUNT = "{\"name\":\"amount\",\"type\":\"double\"}";
    static final String STATUS = "{\"name\":\"status\",\"type\":{\"type\":\"enum\",\"name\":\"Status\","
            + "\"symbols\":[\"NEW\",\"PAID\",\"SHIPPED\"]}}";
    static final String CHANNEL = "{\"name\":\"channel\",\"type\":\"string\",\"default\":\"web\"}";
    static final String COUPON = "{\"name\":\"coupon\",\"type\":\"string\",\"default\":\"\"}";

    static String order(String... fields) {
        return "{\"type\":\"record\",\"name\":\"Order\",\"namespace\":\"training\",\"fields\":["
                + String.join(",", fields) + "]}";
    }

    static final List<String> MODES = List.of("BACKWARD", "FORWARD", "FULL", "BACKWARD_TRANSITIVE",
            "FORWARD_TRANSITIVE", "FULL_TRANSITIVE");

    static final String V1 = order(ORDER_ID, QUANTITY, AMOUNT, STATUS, CHANNEL, COUPON);
    static final String V2 = order(ORDER_ID, QUANTITY, AMOUNT, STATUS, CHANNEL);

    /** The candidates, each a change to v2. The key is what you should predict a result for. */
    static Map<String, String> candidates() {
        Map<String, String> candidates = new LinkedHashMap<>();
        candidates.put("C1  add currency (string) WITH default",
                order(ORDER_ID, QUANTITY, AMOUNT, STATUS, CHANNEL, "{\"name\":\"currency\",\"type\":\"string\",\"default\":\"EUR\"}"));
        candidates.put("C2  add currency (string) WITHOUT default",
                order(ORDER_ID, QUANTITY, AMOUNT, STATUS, CHANNEL, "{\"name\":\"currency\",\"type\":\"string\"}"));
        candidates.put("C3  add notes as [null,string], default null",
                order(ORDER_ID, QUANTITY, AMOUNT, STATUS, CHANNEL,
                        "{\"name\":\"notes\",\"type\":[\"null\",\"string\"],\"default\":null}"));
        candidates.put("C4  remove amount (it has no default)",
                order(ORDER_ID, QUANTITY, STATUS, CHANNEL));
        candidates.put("C5  remove channel (it has a default)",
                order(ORDER_ID, QUANTITY, AMOUNT, STATUS));
        candidates.put("C6  quantity: int -> long",
                order(ORDER_ID, "{\"name\":\"quantity\",\"type\":\"long\"}", AMOUNT, STATUS, CHANNEL));
        candidates.put("C7  amount: double -> float",
                order(ORDER_ID, QUANTITY, "{\"name\":\"amount\",\"type\":\"float\"}", STATUS, CHANNEL));
        candidates.put("C8  rename orderId -> id (no alias)",
                order("{\"name\":\"id\",\"type\":\"string\"}", QUANTITY, AMOUNT, STATUS, CHANNEL));
        candidates.put("C9  add enum symbol CANCELLED",
                order(ORDER_ID, QUANTITY, AMOUNT,
                        "{\"name\":\"status\",\"type\":{\"type\":\"enum\",\"name\":\"Status\","
                                + "\"symbols\":[\"NEW\",\"PAID\",\"SHIPPED\",\"CANCELLED\"]}}",
                        CHANNEL));
        candidates.put("C10 reorder the fields",
                order(AMOUNT, ORDER_ID, CHANNEL, STATUS, QUANTITY));
        candidates.put("C11 add coupon back as int, default 0",
                order(ORDER_ID, QUANTITY, AMOUNT, STATUS, CHANNEL, "{\"name\":\"coupon\",\"type\":\"int\",\"default\":0}"));
        return candidates;
    }

    public static void main(String[] args) throws Exception {
        boolean verbose = args.length > 0 && args[0].equals("verbose");
        Map<String, String> candidates = candidates();

        Properties props = Config.loadWithRegistry();
        Map<String, String> clientConfig = props.stringPropertyNames().stream()
                .collect(Collectors.toMap(k -> k, props::getProperty));
        SchemaRegistryClient client = new CachedSchemaRegistryClient(props.getProperty("schema.registry.url"), 100, clientConfig);

        // results.get(candidate).get(mode) = null when accepted, otherwise the list of reasons
        Map<String, Map<String, List<String>>> results = new LinkedHashMap<>();
        candidates.keySet().forEach(c -> results.put(c, new LinkedHashMap<>()));

        for (String mode : MODES) {
            String subject = "compat-matrix-" + mode.toLowerCase().replace('_', '-');
            client.updateCompatibility(subject, "NONE");
            client.register(subject, new AvroSchema(V1));
            client.register(subject, new AvroSchema(V2));
            client.updateCompatibility(subject, mode);
            for (Map.Entry<String, String> candidate : candidates.entrySet()) {
                List<String> problems = client.testCompatibilityVerbose(subject, new AvroSchema(candidate.getValue()));
                results.get(candidate.getKey()).put(mode, new ArrayList<>(problems));
            }
        }

        System.out.printf("%-46s", "change (against v2; v1 also counts for _TRANSITIVE)");
        MODES.forEach(m -> System.out.printf(" %-9s", abbreviate(m)));
        System.out.println();
        for (Map.Entry<String, Map<String, List<String>>> row : results.entrySet()) {
            System.out.printf("%-46s", row.getKey());
            MODES.forEach(m -> System.out.printf(" %-9s", row.getValue().get(m).isEmpty() ? "ok" : "FAIL"));
            System.out.println();
        }
        if (verbose) {
            System.out.println();
            for (Map.Entry<String, Map<String, List<String>>> row : results.entrySet()) {
                for (String mode : MODES) {
                    List<String> problems = row.getValue().get(mode);
                    if (!problems.isEmpty()) {
                        System.out.printf("%s under %s:%n", row.getKey(), mode);
                        problems.forEach(p -> System.out.println("    " + p));
                    }
                }
            }
        }
    }

    static String abbreviate(String mode) {
        return mode.replace("BACKWARD", "BACK").replace("FORWARD", "FWD").replace("TRANSITIVE", "TRANS");
    }
}

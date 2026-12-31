package training.module02;

import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;
import training.common.Config;

/**
 * Lab 02 tool: ask the registry whether a schema file would be accepted as the next version of a subject,
 * WITHOUT registering it. It uses the compatibility level that is configured for the subject.
 *
 * Usage: SchemaCompatChecker <subject> <schemaName>
 *   schemaName: a file in src/main/resources/avro, without .avsc
 */
public class SchemaCompatChecker {

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.out.println("Usage: SchemaCompatChecker <subject> <schemaName>");
            return;
        }
        String subject = args[0];
        AvroSchema candidate = new AvroSchema(AvroFiles.load(args[1]));

        Properties props = Config.loadWithRegistry();
        Map<String, String> clientConfig = props.stringPropertyNames().stream()
                .collect(Collectors.toMap(k -> k, props::getProperty));
        SchemaRegistryClient client = new CachedSchemaRegistryClient(props.getProperty("schema.registry.url"), 100, clientConfig);

        List<String> problems = client.testCompatibilityVerbose(subject, candidate);
        if (problems.isEmpty()) {
            System.out.printf("COMPATIBLE: %s would be accepted as the next version of %s%n", args[1], subject);
        } else {
            System.out.printf("INCOMPATIBLE: %s would be rejected for %s%n", args[1], subject);
            problems.forEach(p -> System.out.println("  " + p));
        }
    }
}

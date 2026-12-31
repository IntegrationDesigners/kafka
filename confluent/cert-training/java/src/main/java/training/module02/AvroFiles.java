package training.module02;

import java.io.IOException;
import java.io.InputStream;
import org.apache.avro.Schema;

/** Loads a schema from src/main/resources/avro/<name>.avsc (on the classpath as avro/<name>.avsc). */
final class AvroFiles {

    private AvroFiles() {}

    static Schema load(String name) throws IOException {
        try (InputStream in = AvroFiles.class.getResourceAsStream("/avro/" + name + ".avsc")) {
            if (in == null) {
                throw new IllegalArgumentException("No such schema file: avro/" + name + ".avsc");
            }
            return new Schema.Parser().parse(in);
        }
    }
}

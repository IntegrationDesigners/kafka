package training.common;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

/** Loads the connection settings shared by all labs. Switch to Cloud with -Dconfig=../config/cloud.properties. */
public final class Config {

    private Config() {}

    public static Properties load() throws IOException {
        Path path = Path.of(System.getProperty("config", "../config/local.properties"));
        Properties props = new Properties();
        try (var reader = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
            props.load(reader);
        }
        return props;
    }

    /** Like {@link #load()}, plus the Schema Registry URL (local default http://localhost:8081). Used from module 02. */
    public static Properties loadWithRegistry() throws IOException {
        Properties props = load();
        props.putIfAbsent("schema.registry.url", "http://localhost:8081");
        return props;
    }
}

package com.decodedstack.kafkatransfer.config;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;

public record Settings(
        String brokers,
        String packetTopic,
        String fileTopic,
        String groupId,
        int chunkSize,
        int maxPacketSizeBytes,
        long maxFileSizeBytes,
        long receiveTimeoutMs,
        String securityProtocol,
        Map<String, String> clientProperties) {
    public static final int MAX_CHUNK_SIZE = 1_000_000;
    public static final int MAX_PACKET_SIZE = 900_000;
    public static final int MAX_FILE_CHUNKS = 100_000;
    private static final long MAX_TIMEOUT_MS = Long.MAX_VALUE / 1_000_000;
    private static final String CLIENT_PROPERTIES_PREFIX = "kafka.client.properties.";
    private static final Set<String> CONTROLLED_PROPERTIES = Set.of(
            "bootstrap.servers",
            "key.serializer",
            "value.serializer",
            "key.deserializer",
            "value.deserializer",
            "group.id",
            "auto.offset.reset",
            "enable.auto.commit",
            "security.protocol",
            "acks",
            "enable.idempotence");

    public Settings {
        clientProperties = Map.copyOf(clientProperties);
    }

    public static Settings load() throws Exception {
        String configuredPath = System.getProperty("kafka.transfer.config");
        if (configuredPath == null || configuredPath.isBlank()) {
            configuredPath = System.getenv("KAFKA_TRANSFER_CONFIG");
        }
        boolean explicitlyConfigured = configuredPath != null && !configuredPath.isBlank();
        Path path = Path.of(explicitlyConfigured ? configuredPath : "config/application.yml");
        Properties properties = new Properties();
        if (Files.exists(path)) {
            if (!Files.isRegularFile(path) || !Files.isReadable(path)) {
                throw new IllegalArgumentException("Configuration file is not readable: " + path);
            }
            try (InputStream input = Files.newInputStream(path)) {
                loadYaml(input, properties);
            }
        } else if (explicitlyConfigured) {
            throw new IllegalArgumentException("Configuration file not found: " + path);
        } else {
            try (InputStream input = Settings.class.getResourceAsStream("/application.yml")) {
                if (input == null) {
                    throw new IllegalStateException("Bundled application.yml is missing");
                }
                loadYaml(input, properties);
            }
        }

        String brokers = required(properties, "kafka.bootstrap-servers", "localhost:9092");
        String packetTopic = required(properties, "kafka.packet-topic", "packet-transfer");
        String fileTopic = required(properties, "kafka.file-topic", "file-transfer");
        String groupId = required(properties, "kafka.group-id", "kafka-transfer");
        String securityProtocol = required(properties, "kafka.security.protocol", "PLAINTEXT");
        int chunkSize = integer(properties, "kafka.chunk-size", 512_000);
        int maxPacketSize = integer(properties, "kafka.max-packet-size-bytes", MAX_PACKET_SIZE);
        long maxFileSize = longValue(properties, "kafka.max-file-size-bytes", 1_073_741_824L);
        long receiveTimeout = longValue(properties, "kafka.receive-timeout-ms", 300_000L);

        requireNonblank("kafka.bootstrap-servers", brokers);
        requireNonblank("kafka.packet-topic", packetTopic);
        requireNonblank("kafka.file-topic", fileTopic);
        requireNonblank("kafka.group-id", groupId);
        requireNonblank("kafka.security.protocol", securityProtocol);
        if (chunkSize < 1 || chunkSize > MAX_CHUNK_SIZE) {
            throw new IllegalArgumentException(
                    "kafka.chunk-size must be between 1 and " + MAX_CHUNK_SIZE);
        }
        if (maxPacketSize < 1 || maxPacketSize > MAX_PACKET_SIZE) {
            throw new IllegalArgumentException(
                    "kafka.max-packet-size-bytes must be between 1 and " + MAX_PACKET_SIZE);
        }
        if (maxFileSize < 1) {
            throw new IllegalArgumentException("kafka.max-file-size-bytes must be positive");
        }
        if (receiveTimeout < 1 || receiveTimeout > MAX_TIMEOUT_MS) {
            throw new IllegalArgumentException(
                    "kafka.receive-timeout-ms must be between 1 and " + MAX_TIMEOUT_MS);
        }
        return new Settings(
                brokers,
                packetTopic,
                fileTopic,
                groupId,
                chunkSize,
                maxPacketSize,
                maxFileSize,
                receiveTimeout,
                securityProtocol,
                clientProperties(properties));
    }

    private static String required(Properties properties, String key, String fallback) {
        String value = properties.getProperty(key, fallback).trim();
        requireNonblank(key, value);
        return value;
    }

    private static void requireNonblank(String key, String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(key + " must not be blank");
        }
    }

    private static int integer(Properties properties, String key, int fallback) {
        try {
            return Integer.parseInt(properties.getProperty(key, Integer.toString(fallback)));
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException(key + " must be an integer", exception);
        }
    }

    private static long longValue(Properties properties, String key, long fallback) {
        try {
            return Long.parseLong(properties.getProperty(key, Long.toString(fallback)));
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException(key + " must be an integer", exception);
        }
    }

    private static Map<String, String> clientProperties(Properties properties) {
        Map<String, String> result = new java.util.HashMap<>();
        for (String key : properties.stringPropertyNames()) {
            if (!key.startsWith(CLIENT_PROPERTIES_PREFIX)) {
                continue;
            }
            String kafkaKey = key.substring(CLIENT_PROPERTIES_PREFIX.length());
            if (kafkaKey.isBlank() || CONTROLLED_PROPERTIES.contains(kafkaKey)) {
                throw new IllegalArgumentException("Kafka client property cannot be overridden: " + kafkaKey);
            }
            result.put(kafkaKey, properties.getProperty(key));
        }
        return result;
    }

    private static void loadYaml(InputStream input, Properties properties) {
        LoaderOptions options = new LoaderOptions();
        options.setAllowDuplicateKeys(false);
        Object document = new Yaml(new SafeConstructor(options)).load(input);
        if (document == null) {
            throw new IllegalArgumentException("Configuration YAML is empty");
        }
        if (!(document instanceof Map<?, ?> map)) {
            throw new IllegalArgumentException("Configuration YAML must contain a mapping");
        }
        flatten(map, "", properties);
    }

    private static void flatten(Map<?, ?> values, String prefix, Properties properties) {
        for (Map.Entry<?, ?> entry : values.entrySet()) {
            String key = prefix.isEmpty() ? entry.getKey().toString() : prefix + "." + entry.getKey();
            Object value = entry.getValue();
            if (value instanceof Map<?, ?> nested) {
                flatten(nested, key, properties);
            } else if (value != null) {
                properties.setProperty(key, resolveEnvironment(value.toString()));
            }
        }
    }

    private static String resolveEnvironment(String value) {
        if (value.startsWith("${") && value.endsWith("}")) {
            String name = value.substring(2, value.length() - 1);
            String resolved = System.getenv(name);
            if (resolved == null || resolved.isBlank()) {
                throw new IllegalArgumentException("Required environment variable is not set: " + name);
            }
            return resolved;
        }
        return value;
    }

    public static String stableGroupSuffix(String kind, String value) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8));
            return kind + "-" + HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is unavailable", exception);
        }
    }

    public Properties producerProperties() {
        Properties properties = new Properties();
        properties.putAll(clientProperties);
        properties.put("bootstrap.servers", brokers);
        properties.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        properties.put("value.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer");
        properties.put("acks", "all");
        properties.put("enable.idempotence", "true");
        properties.put("security.protocol", securityProtocol);
        return properties;
    }

    public Properties consumerProperties(String suffix) {
        return consumerProperties(suffix, "latest");
    }

    public Properties consumerProperties(String suffix, String offsetReset) {
        Properties properties = new Properties();
        properties.putAll(clientProperties);
        properties.put("bootstrap.servers", brokers);
        properties.put("group.id", groupId + "-" + suffix);
        properties.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        properties.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        properties.put("auto.offset.reset", offsetReset);
        properties.put("enable.auto.commit", "false");
        properties.put("security.protocol", securityProtocol);
        return properties;
    }
}

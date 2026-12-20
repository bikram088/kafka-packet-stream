package com.decodedstack.kafkatransfer.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SettingsTest {
    private static final String CONFIG_PROPERTY = "kafka.transfer.config";

    @TempDir Path tempDir;

    @AfterEach
    void clearConfigProperty() {
        System.clearProperty(CONFIG_PROPERTY);
    }

    @Test
    void loadsNestedYamlConfiguration() throws Exception {
        Path config = tempDir.resolve("application.yml");
        Files.writeString(config, """
                kafka:
                  bootstrap-servers: broker1:9092,broker2:9092
                  packet-topic: packets
                  file-topic: files
                  group-id: transfer
                  chunk-size: 4096
                  security:
                    protocol: SASL_SSL
                  client:
                    properties:
                      sasl.mechanism: SCRAM-SHA-512
                """);
        System.setProperty(CONFIG_PROPERTY, config.toString());

        Settings settings = Settings.load();

        assertEquals("broker1:9092,broker2:9092", settings.brokers());
        assertEquals("packets", settings.packetTopic());
        assertEquals("files", settings.fileTopic());
        assertEquals("transfer", settings.groupId());
        assertEquals(4096, settings.chunkSize());
        assertEquals("SASL_SSL", settings.securityProtocol());
        assertEquals("SCRAM-SHA-512", settings.producerProperties().getProperty("sasl.mechanism"));
    }

    @Test
    void usesDefaultsWhenConfigFileIsEmpty() throws Exception {
        Path config = tempDir.resolve("empty.yml");
        Files.writeString(config, "{}");
        System.setProperty(CONFIG_PROPERTY, config.toString());

        Settings settings = Settings.load();

        assertEquals("localhost:9092", settings.brokers());
        assertEquals("packet-transfer", settings.packetTopic());
        assertEquals("file-transfer", settings.fileTopic());
        assertEquals("kafka-transfer", settings.groupId());
        assertEquals(512_000, settings.chunkSize());
        assertEquals(Settings.MAX_PACKET_SIZE, settings.maxPacketSizeBytes());
        assertEquals(1_073_741_824L, settings.maxFileSizeBytes());
        assertEquals(300_000L, settings.receiveTimeoutMs());
        assertEquals("PLAINTEXT", settings.securityProtocol());
    }

    @Test
    void rejectsChunkSizesOutsideSupportedRange() throws Exception {
        Path config = tempDir.resolve("invalid.yml");
        Files.writeString(config, "kafka:\n  chunk-size: 1000001\n");
        System.setProperty(CONFIG_PROPERTY, config.toString());

        IllegalArgumentException error =
                assertThrows(IllegalArgumentException.class, Settings::load);

        assertEquals("kafka.chunk-size must be between 1 and 1000000", error.getMessage());
    }

    @Test
    void failsIfAnExplicitConfigFileDoesNotExist() {
        Path missingConfig = tempDir.resolve("missing.yml");
        System.setProperty(CONFIG_PROPERTY, missingConfig.toString());

        IllegalArgumentException error =
                assertThrows(IllegalArgumentException.class, Settings::load);

        assertEquals("Configuration file not found: " + missingConfig, error.getMessage());
    }

    @Test
    void buildsConsumerPropertiesForTheRequestedGroupAndOffset() {
        Settings settings =
                new Settings(
                        "broker:9092",
                        "packets",
                        "files",
                        "base",
                        64_000,
                        Settings.MAX_PACKET_SIZE,
                        1_073_741_824L,
                        300_000L,
                        "PLAINTEXT",
                        Map.of("sasl.mechanism", "SCRAM-SHA-512"));

        Properties properties = settings.consumerProperties("packet-123", "earliest");

        assertEquals("base-packet-123", properties.getProperty("group.id"));
        assertEquals("earliest", properties.getProperty("auto.offset.reset"));
        assertEquals("false", properties.getProperty("enable.auto.commit"));
        assertEquals("broker:9092", properties.getProperty("bootstrap.servers"));
        assertEquals("SCRAM-SHA-512", properties.getProperty("sasl.mechanism"));
    }

    @Test
    void createsStableCollisionResistantConsumerGroupSuffixes() {
        assertEquals(
                Settings.stableGroupSuffix("packet", "same"),
                Settings.stableGroupSuffix("packet", "same"));
        assertNotEquals(
                Settings.stableGroupSuffix("packet", "same"),
                Settings.stableGroupSuffix("packet", "different"));
    }
}

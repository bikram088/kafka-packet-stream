package com.decodedstack.kafkatransfer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.decodedstack.kafkatransfer.config.Settings;
import com.decodedstack.kafkatransfer.file.FileTransfer;
import com.decodedstack.kafkatransfer.packet.Packets;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

@EnabledIfEnvironmentVariable(named = "KAFKA_TEST_BOOTSTRAP_SERVERS", matches = ".+")
class KafkaTransferIntegrationTest {
    private static final String RUN_ID = UUID.randomUUID().toString().replace("-", "");
    private static AdminClient admin;
    private static Settings settings;
    private static String packetTopic;
    private static String fileTopic;

    @BeforeAll
    static void createTopics() throws Exception {
        String brokers = System.getenv("KAFKA_TEST_BOOTSTRAP_SERVERS");
        packetTopic = "kafka-packet-it-packets-" + RUN_ID;
        fileTopic = "kafka-packet-it-files-" + RUN_ID;
        settings = new Settings(
                brokers,
                packetTopic,
                fileTopic,
                "kafka-packet-it-" + RUN_ID,
                512 * 1024,
                Settings.MAX_PACKET_SIZE,
                10_000_000L,
                15_000L,
                "PLAINTEXT",
                Map.of());

        Properties adminProperties = new Properties();
        adminProperties.put("bootstrap.servers", brokers);
        adminProperties.put("security.protocol", settings.securityProtocol());
        adminProperties.putAll(settings.clientProperties());
        admin = AdminClient.create(adminProperties);
        admin.createTopics(java.util.List.of(
                        new NewTopic(packetTopic, 1, (short) 1),
                        new NewTopic(fileTopic, 1, (short) 1)))
                .all()
                .get(30, TimeUnit.SECONDS);
    }

    @AfterAll
    static void deleteTopics() throws Exception {
        if (admin != null) {
            try {
                admin.deleteTopics(java.util.List.of(packetTopic, fileTopic))
                        .all()
                        .get(30, TimeUnit.SECONDS);
            } finally {
                admin.close(Duration.ofSeconds(5));
            }
        }
    }

    @Test
    void sendsPacketThatCanBeReceivedLater() throws Exception {
        String packet = "integration packet " + RUN_ID;

        Packets.send(settings, packet);

        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (PrintStream output = new PrintStream(bytes, true, java.nio.charset.StandardCharsets.UTF_8)) {
            Packets.receive(settings, packet, output);
        }

        assertEquals(packet + System.lineSeparator(), bytes.toString(java.nio.charset.StandardCharsets.UTF_8));
    }

    @Test
    void sendsChunkedFileThatCanBeReceivedLater(@TempDir Path tempDir) throws Exception {
        byte[] content = new byte[5 * 1024 * 1024 + 137];
        new java.util.Random(42).nextBytes(content);
        Path source = tempDir.resolve("integration-file-" + RUN_ID + ".bin");
        Files.write(source, content);

        FileTransfer.send(settings, source);

        ByteArrayOutputStream received = new ByteArrayOutputStream();
        FileTransfer.receive(settings, source.getFileName().toString(), received);

        assertArrayEquals(content, received.toByteArray());
    }
}

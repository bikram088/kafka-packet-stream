package com.decodedstack.kafkatransfer.packet;

import com.decodedstack.kafkatransfer.config.Settings;
import com.decodedstack.kafkatransfer.kafka.ConsumerOffsets;
import com.decodedstack.kafkatransfer.kafka.KafkaRecordReceiver;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class Packets {
    private static final Logger LOGGER = LoggerFactory.getLogger(Packets.class);

    private Packets() {}

    public static void send(Settings settings, String text) throws Exception {
        byte[] value = text.getBytes(StandardCharsets.UTF_8);
        if (value.length > settings.maxPacketSizeBytes()) {
            throw new IllegalArgumentException(
                    "Packet exceeds configured limit of " + settings.maxPacketSizeBytes() + " bytes");
        }
        LOGGER.info(
                "Publishing packet to topic '{}' ({} bytes)",
                settings.packetTopic(),
                value.length);
        String groupSuffix = Settings.stableGroupSuffix("packet", text);
        ConsumerOffsets.initializeToEndIfMissing(settings, settings.packetTopic(), groupSuffix);
        try (KafkaProducer<String, byte[]> producer =
                new KafkaProducer<>(settings.producerProperties())) {
            ProducerRecord<String, byte[]> record =
                    new ProducerRecord<>(settings.packetTopic(), groupSuffix, value);
            RecordMetadata metadata = producer.send(record).get();
            LOGGER.info(
                    "Packet published to topic '{}' partition {} at offset {}",
                    metadata.topic(),
                    metadata.partition(),
                    metadata.offset());
        }
    }

    public static void receive(Settings settings, String wanted, PrintStream output) throws Exception {
        String groupSuffix = Settings.stableGroupSuffix("packet", wanted);
        KafkaRecordReceiver.await(
                settings,
                settings.packetTopic(),
                groupSuffix,
                "a matching packet '" + wanted + "'",
                (consumer, record) -> {
                    boolean matchingKey = wanted.equals(record.key())
                            || groupSuffix.equals(record.key());
                    if (!matchingKey || record.value() == null) {
                        LOGGER.debug(
                                "Ignoring packet at partition {} offset {} because its key did not match",
                                record.partition(),
                                record.offset());
                        return false;
                    }

                    output.println(new String(record.value(), StandardCharsets.UTF_8));
                    output.flush();
                    if (output.checkError()) {
                        throw new IOException("Could not write received packet to stdout");
                    }
                    LOGGER.info(
                            "Matching packet found at partition {} offset {}",
                            record.partition(),
                            record.offset());
                    consumer.commitSync(
                            Map.of(new TopicPartition(record.topic(), record.partition()),
                                    new OffsetAndMetadata(record.offset() + 1)));
                    LOGGER.info(
                            "Committed consumer offset after writing packet from topic '{}'",
                            settings.packetTopic());
                    return true;
                });
    }
}

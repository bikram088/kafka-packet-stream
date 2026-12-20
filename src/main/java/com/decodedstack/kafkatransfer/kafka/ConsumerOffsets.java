package com.decodedstack.kafkatransfer.kafka;

import com.decodedstack.kafkatransfer.config.Settings;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class ConsumerOffsets {
    private static final Logger LOGGER = LoggerFactory.getLogger(ConsumerOffsets.class);
    private static final Duration METADATA_TIMEOUT = Duration.ofSeconds(10);

    private ConsumerOffsets() {}

    public static void initializeToEndIfMissing(Settings settings, String topic, String suffix) {
        try (KafkaConsumer<String, byte[]> consumer =
                new KafkaConsumer<>(settings.consumerProperties(suffix, "latest"))) {
            var partitions = consumer.partitionsFor(topic, METADATA_TIMEOUT).stream()
                    .map(info -> new TopicPartition(topic, info.partition()))
                    .collect(java.util.stream.Collectors.toSet());
            if (partitions.isEmpty()) {
                throw new IllegalStateException("Kafka topic has no partitions: " + topic);
            }

            consumer.assign(partitions);
            Map<TopicPartition, OffsetAndMetadata> committed = consumer.committed(partitions);
            Set<TopicPartition> missingOffsets = new HashSet<>(partitions);
            missingOffsets.removeIf(partition -> committed.get(partition) != null);
            if (missingOffsets.isEmpty()) {
                return;
            }

            Map<TopicPartition, Long> endOffsets =
                    consumer.endOffsets(missingOffsets, METADATA_TIMEOUT);
            Map<TopicPartition, OffsetAndMetadata> initialOffsets = new HashMap<>();
            endOffsets.forEach((partition, offset) ->
                    initialOffsets.put(partition, new OffsetAndMetadata(offset)));
            consumer.commitSync(initialOffsets);
            LOGGER.info(
                    "Initialized consumer group '{}' at the current end of topic '{}'",
                    settings.groupId() + "-" + suffix,
                    topic);
        }
    }
}

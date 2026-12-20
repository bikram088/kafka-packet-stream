package com.decodedstack.kafkatransfer.kafka;

import com.decodedstack.kafkatransfer.config.Settings;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Owns the common Kafka consumer lifecycle for one receive operation. */
public final class KafkaRecordReceiver {
    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaRecordReceiver.class);
    private static final long MAX_POLL_MS = 500;

    private KafkaRecordReceiver() {}

    /** Returns true from the handler when the requested item has been fully received. */
    @FunctionalInterface
    public interface RecordHandler {
        boolean onRecord(
                KafkaConsumer<String, byte[]> consumer,
                ConsumerRecord<String, byte[]> record)
                throws Exception;
    }

    public static void await(
            Settings settings,
            String topic,
            String groupSuffix,
            String requestDescription,
            RecordHandler handler)
            throws Exception {
        long deadline = System.nanoTime() + Duration.ofMillis(settings.receiveTimeoutMs()).toNanos();
        String groupId = settings.groupId() + "-" + groupSuffix;
        LOGGER.info(
                "Waiting for {} on topic '{}' with consumer group '{}' (timeout {} ms)",
                requestDescription,
                topic,
                groupId,
                settings.receiveTimeoutMs());

        ConsumerOffsets.initializeToEndIfMissing(settings, topic, groupSuffix);
        try (KafkaConsumer<String, byte[]> consumer =
                new KafkaConsumer<>(settings.consumerProperties(groupSuffix, "none"))) {
            consumer.subscribe(List.of(topic));
            boolean listeningLogged = false;
            while (true) {
                long remainingNanos = deadline - System.nanoTime();
                if (remainingNanos <= 0) {
                    throw new TimeoutException(
                            "Timed out after " + settings.receiveTimeoutMs()
                                    + " ms waiting for " + requestDescription);
                }

                long pollMs = Math.max(
                        1,
                        Math.min(MAX_POLL_MS, Duration.ofNanos(remainingNanos).toMillis()));
                var records = consumer.poll(Duration.ofMillis(pollMs));
                if (!listeningLogged && !consumer.assignment().isEmpty()) {
                    LOGGER.info("Listening for {} on topic '{}' partitions {}",
                            requestDescription,
                            topic,
                            consumer.assignment());
                    listeningLogged = true;
                }

                for (ConsumerRecord<String, byte[]> record : records) {
                    if (handler.onRecord(consumer, record)) {
                        return;
                    }
                }
            }
        }
    }
}

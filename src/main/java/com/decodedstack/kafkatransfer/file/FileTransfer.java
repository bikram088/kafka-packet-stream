package com.decodedstack.kafkatransfer.file;

import com.decodedstack.kafkatransfer.config.Settings;
import com.decodedstack.kafkatransfer.kafka.ConsumerOffsets;
import com.decodedstack.kafkatransfer.kafka.KafkaRecordReceiver;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class FileTransfer {
    private static final Logger LOGGER = LoggerFactory.getLogger(FileTransfer.class);
    private static final int DIGEST_BUFFER_SIZE = 64 * 1024;
    private static final int MAX_ACTIVE_TRANSFERS = 128;

    private FileTransfer() {}

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static String header(Headers headers, String key) throws IOException {
        var value = headers.lastHeader(key);
        if (value == null || value.value() == null) {
            throw new IOException("File transfer record is missing header: " + key);
        }
        return new String(value.value(), StandardCharsets.UTF_8);
    }

    private static String optionalHeader(Headers headers, String key) {
        var value = headers.lastHeader(key);
        return value == null || value.value() == null
                ? ""
                : new String(value.value(), StandardCharsets.UTF_8);
    }

    public static void send(Settings settings, Path path) throws Exception {
        Path source = path.toAbsolutePath().normalize();
        if (!Files.isRegularFile(source)) {
            throw new IllegalArgumentException("Source file not found: " + source);
        }

        long size = Files.size(source);
        if (size > settings.maxFileSizeBytes()) {
            throw new IllegalArgumentException(
                    "File exceeds configured limit of " + settings.maxFileSizeBytes() + " bytes");
        }
        int chunkSize = settings.chunkSize();
        long chunkCount = chunkCount(size, chunkSize);
        int total = Math.toIntExact(chunkCount);
        if (total > Settings.MAX_FILE_CHUNKS) {
            throw new IllegalArgumentException("File requires too many Kafka chunks: " + total);
        }

        String checksum = checksum(source);
        String id = java.util.UUID.randomUUID().toString();
        String name = source.getFileName().toString();
        String groupSuffix = Settings.stableGroupSuffix("file", name);
        MessageDigest sentDigest = sha256();
        long sentBytes = 0;

        ConsumerOffsets.initializeToEndIfMissing(settings, settings.fileTopic(), groupSuffix);
        try (KafkaProducer<String, byte[]> producer =
                        new KafkaProducer<>(settings.producerProperties());
                InputStream input = Files.newInputStream(source)) {
            sendRecord(producer, settings, id, name, "manifest", -1, total, size, checksum, new byte[0]);
            for (int index = 0; index < total; index++) {
                int expectedLength = (int) Math.min(chunkSize, size - sentBytes);
                byte[] chunk = input.readNBytes(expectedLength);
                if (chunk.length != expectedLength) {
                    throw new IOException("Source file changed while it was being sent: " + source);
                }
                sentDigest.update(chunk);
                sentBytes += chunk.length;
                sendRecord(
                        producer,
                        settings,
                        id,
                        name,
                        "chunk",
                        index,
                        total,
                        size,
                        checksum,
                        chunk);
            }
            if (input.read() != -1 || sentBytes != size || !checksum.equals(hex(sentDigest.digest()))) {
                throw new IOException("Source file changed while it was being sent: " + source);
            }
            sendRecord(producer, settings, id, name, "complete", -1, total, size, checksum, new byte[0]);
        }

        LOGGER.info("Published file '{}' ({} bytes), transfer {}", name, size, id);
    }

    private static long chunkCount(long size, int chunkSize) {
        return size / chunkSize + (size % chunkSize == 0 ? 0 : 1);
    }

    private static String checksum(Path path) throws IOException {
        MessageDigest digest = sha256();
        try (InputStream input = Files.newInputStream(path)) {
            byte[] buffer = new byte[DIGEST_BUFFER_SIZE];
            int count;
            while ((count = input.read(buffer)) != -1) {
                digest.update(buffer, 0, count);
            }
        }
        return hex(digest.digest());
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is unavailable", exception);
        }
    }

    private static String hex(byte[] digest) {
        return java.util.HexFormat.of().formatHex(digest);
    }

    private static void sendRecord(
            KafkaProducer<String, byte[]> producer,
            Settings settings,
            String id,
            String filename,
            String type,
            int index,
            int total,
            long size,
            String checksum,
            byte[] value)
            throws Exception {
        ProducerRecord<String, byte[]> record =
                new ProducerRecord<>(settings.fileTopic(), filename, value);
        record.headers()
                .add(new RecordHeader("transferId", bytes(id)))
                .add(new RecordHeader("filename", bytes(filename)))
                .add(new RecordHeader("type", bytes(type)))
                .add(new RecordHeader("index", bytes(Integer.toString(index))))
                .add(new RecordHeader("total", bytes(Integer.toString(total))))
                .add(new RecordHeader("size", bytes(Long.toString(size))))
                .add(new RecordHeader("sha256", bytes(checksum)));
        producer.send(record).get();
    }

    public static void receive(Settings settings, String wanted, OutputStream output) throws Exception {
        Map<String, TransferState> transfers = new HashMap<>();
        String groupSuffix = Settings.stableGroupSuffix("file", wanted);
        try {
            KafkaRecordReceiver.await(
                    settings,
                    settings.fileTopic(),
                    groupSuffix,
                    "file '" + wanted + "'",
                    (consumer, record) -> {
                        if (!wanted.equals(optionalHeader(record.headers(), "filename"))) {
                            return false;
                        }
                        return processRecord(settings, consumer, record, transfers, output);
                    });
        } finally {
            for (TransferState state : transfers.values()) {
                state.close();
            }
        }
    }

    private static boolean processRecord(
            Settings settings,
            KafkaConsumer<String, byte[]> consumer,
            ConsumerRecord<String, byte[]> record,
            Map<String, TransferState> transfers,
            OutputStream output)
            throws Exception {
        Headers headers = record.headers();
        String id = header(headers, "transferId");
        String filename = header(headers, "filename");
        String type = header(headers, "type");
        int total = integerHeader(headers, "total");
        long size = optionalLongHeader(headers, "size");
        String checksum = optionalHeader(headers, "sha256");
        if (!filename.equals(record.key()) && !id.equals(record.key())) {
            throw new IOException("File transfer key does not match its filename or transfer ID");
        }

        return switch (type) {
            case "manifest" -> {
                if (transfers.containsKey(id)) {
                    throw new IOException("Duplicate manifest for file transfer " + id);
                }
                if (transfers.size() >= MAX_ACTIVE_TRANSFERS) {
                    throw new IOException("Too many incomplete file transfers are pending");
                }
                transfers.put(id, new TransferState(settings, id, total, size, checksum));
                yield false;
            }
            case "chunk" -> {
                TransferState state = requireState(transfers, id);
                byte[] chunk = record.value();
                long activeBytes = pendingBytes(transfers);
                if (chunk == null
                        || chunk.length > settings.maxFileSizeBytes() - activeBytes) {
                    throw new IOException("Pending file data exceeds the configured size limit");
                }
                state.append(
                        integerHeader(headers, "index"),
                        total,
                        size,
                        checksum,
                        chunk);
                yield false;
            }
            case "complete" -> {
                TransferState state = requireState(transfers, id);
                state.verifyMetadata(total, size, checksum);
                long receivedSize = state.size();
                state.writeTo(output);
                consumer.commitSync(
                        Map.of(
                                new TopicPartition(record.topic(), record.partition()),
                                new OffsetAndMetadata(record.offset() + 1)));
                state.close();
                transfers.remove(id);
                LOGGER.info(
                        "Received and committed file '{}' ({} bytes), transfer {}",
                        optionalHeader(headers, "filename"),
                        receivedSize,
                        id);
                yield true;
            }
            default -> throw new IOException("Unknown file transfer record type: " + type);
        };
    }

    private static long pendingBytes(Map<String, TransferState> transfers) throws IOException {
        long total = 0;
        try {
            for (TransferState state : transfers.values()) {
                total = Math.addExact(total, state.size());
            }
        } catch (ArithmeticException exception) {
            throw new IOException("Pending file data size overflow", exception);
        }
        return total;
    }

    private static TransferState requireState(Map<String, TransferState> transfers, String id)
            throws IOException {
        TransferState state = transfers.get(id);
        if (state == null) {
            throw new IOException("File transfer record arrived without a manifest: " + id);
        }
        return state;
    }

    private static int integerHeader(Headers headers, String key) throws IOException {
        try {
            return Integer.parseInt(header(headers, key));
        } catch (NumberFormatException exception) {
            throw new IOException("Invalid file transfer header: " + key, exception);
        }
    }

    private static long optionalLongHeader(Headers headers, String key) throws IOException {
        String value = optionalHeader(headers, key);
        if (value.isEmpty()) {
            return -1;
        }
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException exception) {
            throw new IOException("Invalid file transfer header: " + key, exception);
        }
    }

    static final class TransferState implements AutoCloseable {
        private final String id;
        private final int totalChunks;
        private final int chunkSize;
        private final long maxFileSizeBytes;
        private final long expectedSize;
        private final String expectedChecksum;
        private final Path temporaryFile;
        private final OutputStream spool;
        private final MessageDigest digest = sha256();
        private int nextIndex;
        private long receivedSize;

        TransferState(Settings settings, String id, int totalChunks, long size, String checksum)
                throws IOException {
            if (totalChunks < 0 || totalChunks > Settings.MAX_FILE_CHUNKS) {
                throw new IOException("Invalid file chunk count: " + totalChunks);
            }
            if (size < -1 || size > settings.maxFileSizeBytes()) {
                throw new IOException("Invalid or oversized file length: " + size);
            }
            if (size >= 0 && chunkCount(size, settings.chunkSize()) != totalChunks) {
                throw new IOException("File length and chunk count do not agree");
            }
            if (!checksum.isEmpty() && !checksum.matches("[0-9a-f]{64}")) {
                throw new IOException("Invalid SHA-256 checksum in file manifest");
            }

            this.id = id;
            this.totalChunks = totalChunks;
            this.chunkSize = settings.chunkSize();
            this.maxFileSizeBytes = settings.maxFileSizeBytes();
            this.expectedSize = size;
            this.expectedChecksum = checksum;
            Path temporaryDirectory = Path.of(
                    System.getProperty("kafka.transfer.temp.dir", System.getProperty("java.io.tmpdir")));
            Files.createDirectories(temporaryDirectory);
            temporaryFile = Files.createTempFile(temporaryDirectory, "kafka-packet-", ".part");
            try {
                spool = new BufferedOutputStream(Files.newOutputStream(temporaryFile));
            } catch (IOException exception) {
                Files.deleteIfExists(temporaryFile);
                throw exception;
            }
        }

        void append(int index, int total, long size, String checksum, byte[] chunk) throws IOException {
            verifyMetadata(total, size, checksum);
            if (chunk == null || index != nextIndex || index >= totalChunks) {
                throw new IOException("Unexpected file chunk index for transfer " + id + ": " + index);
            }
            if (chunk.length == 0 || chunk.length > Settings.MAX_CHUNK_SIZE) {
                throw new IOException("Invalid file chunk size for transfer " + id);
            }
            if (expectedSize >= 0) {
                long expectedLength = Math.min(
                        chunkSize,
                        expectedSize - receivedSize);
                if (chunk.length != expectedLength) {
                    throw new IOException("File chunk size does not match manifest for transfer " + id);
                }
            }
            if (receivedSize + chunk.length > maxFileSizeBytes) {
                throw new IOException("File transfer exceeds the supported file size");
            }
            spool.write(chunk);
            digest.update(chunk);
            receivedSize += chunk.length;
            nextIndex++;
        }

        void verifyMetadata(int total, long size, String checksum) throws IOException {
            if (total != totalChunks
                    || (expectedSize >= 0 && size != expectedSize)
                    || !expectedChecksum.equals(checksum)) {
                throw new IOException("File transfer metadata changed for transfer " + id);
            }
        }

        long size() {
            return receivedSize;
        }

        void writeTo(OutputStream output) throws IOException {
            if (nextIndex != totalChunks) {
                throw new IOException("File transfer is missing chunks: " + id);
            }
            if (expectedSize >= 0 && receivedSize != expectedSize) {
                throw new IOException("File transfer length does not match manifest: " + id);
            }
            String actualChecksum = hex(digest.digest());
            if (!expectedChecksum.isEmpty() && !expectedChecksum.equals(actualChecksum)) {
                throw new IOException("File transfer checksum verification failed: " + id);
            }

            spool.close();
            try (InputStream input = Files.newInputStream(temporaryFile)) {
                input.transferTo(output);
            }
            output.flush();
            if (output instanceof PrintStream printStream && printStream.checkError()) {
                throw new IOException("Could not write received file to stdout");
            }
        }

        @Override
        public void close() {
            try {
                spool.close();
            } catch (IOException exception) {
                LOGGER.warn("Could not close temporary file transfer spool {}", temporaryFile, exception);
            }
            try {
                Files.deleteIfExists(temporaryFile);
            } catch (IOException exception) {
                LOGGER.warn("Could not delete temporary file transfer spool {}", temporaryFile, exception);
            }
        }
    }
}

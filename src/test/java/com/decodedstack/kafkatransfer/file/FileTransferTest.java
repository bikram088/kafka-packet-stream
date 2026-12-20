package com.decodedstack.kafkatransfer.file;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.decodedstack.kafkatransfer.config.Settings;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FileTransferTest {
    @TempDir java.nio.file.Path tempDir;

    @Test
    void spoolsAndWritesChunksInOrderAfterChecksumVerification() throws Exception {
        byte[] content = {0, 1, 2, (byte) 0xff, 10, 13};
        String checksum = checksum(content);
        ByteArrayOutputStream output = new ByteArrayOutputStream();

        try (FileTransfer.TransferState state = state(2, content.length, checksum)) {
            state.append(0, 2, content.length, checksum, new byte[] {0, 1, 2, (byte) 0xff});
            state.append(1, 2, content.length, checksum, new byte[] {10, 13});
            state.writeTo(output);
        }

        assertArrayEquals(content, output.toByteArray());
    }

    @Test
    void handlesEmptyFiles() throws Exception {
        String checksum = checksum(new byte[0]);
        ByteArrayOutputStream output = new ByteArrayOutputStream();

        try (FileTransfer.TransferState state = state(0, 0, checksum)) {
            state.writeTo(output);
        }

        assertArrayEquals(new byte[0], output.toByteArray());
    }

    @Test
    void rejectsMissingOutOfOrderOrCorruptedChunks() throws Exception {
        String checksum = checksum("abcdefgh".getBytes(StandardCharsets.UTF_8));
        try (FileTransfer.TransferState state = state(2, 8, checksum)) {
            assertThrows(
                    java.io.IOException.class,
                    () -> state.append(1, 2, 8, checksum, "efgh".getBytes(StandardCharsets.UTF_8)));
        }

        try (FileTransfer.TransferState state = state(1, 4, checksum)) {
            state.append(0, 1, 4, checksum, "xxxx".getBytes(StandardCharsets.UTF_8));
            assertThrows(java.io.IOException.class, () -> state.writeTo(new ByteArrayOutputStream()));
        }
    }

    @Test
    void rejectsChunksExceedingTheDeclaredFileSize() throws Exception {
        String checksum = checksum(new byte[] {1});
        try (FileTransfer.TransferState state = state(1, 1, checksum)) {
            assertThrows(
                    java.io.IOException.class,
                    () -> state.append(0, 1, 1, checksum, new byte[] {1, 2}));
        }
    }

    private FileTransfer.TransferState state(int chunks, long size, String checksum) throws Exception {
        return new FileTransfer.TransferState(settings(), "transfer-id", chunks, size, checksum);
    }

    private Settings settings() {
        return new Settings(
                "broker:9092",
                "packets",
                "files",
                "base",
                4,
                Settings.MAX_PACKET_SIZE,
                10_000L,
                1_000L,
                "PLAINTEXT",
                Map.of());
    }

    private String checksum(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }
}

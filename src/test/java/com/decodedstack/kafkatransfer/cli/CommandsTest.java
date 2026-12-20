package com.decodedstack.kafkatransfer.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintWriter;
import org.junit.jupiter.api.Test;
import picocli.CommandLine;

class CommandsTest {
    @Test
    void showsHelpWithoutConnectingToKafka() {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        CommandLine command = new CommandLine(new Commands.Root());
        command.setOut(new PrintWriter(output, true));

        int exitCode = command.execute("--help");

        assertEquals(0, exitCode);
        String help = output.toString();
        assertTrue(help.contains("send-packet"));
        assertTrue(help.contains("receive-file"));
    }

    @Test
    void reportsMissingPacketArgumentWithoutConnectingToKafka() {
        CommandLine command = new CommandLine(new Commands.Root());
        command.setErr(new PrintWriter(new ByteArrayOutputStream(), true));

        assertEquals(2, command.execute("send-packet"));
    }
}

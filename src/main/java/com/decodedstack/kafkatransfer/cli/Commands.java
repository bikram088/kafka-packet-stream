package com.decodedstack.kafkatransfer.cli;

import com.decodedstack.kafkatransfer.config.Settings;
import com.decodedstack.kafkatransfer.file.FileTransfer;
import com.decodedstack.kafkatransfer.packet.Packets;
import java.nio.file.Path;
import java.util.concurrent.Callable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Parameters;

public final class Commands {
    private static final Logger LOGGER = LoggerFactory.getLogger(Commands.class);

    @Command(
            name = "kafka-transfer",
            mixinStandardHelpOptions = true,
            version = "Kafka Transfer 0.1.0",
            description = "Send packets and files through Kafka.",
            subcommands = {
                SendPacket.class,
                ReceivePacket.class,
                SendFile.class,
                ReceiveFile.class
            })
    public static class Root implements Runnable {
        @Override
        public void run() {
            CommandLine.usage(this, System.out);
        }
    }

    public abstract static class Base implements Callable<Integer> {
        protected Settings settings() throws Exception {
            return Settings.load();
        }

        protected int fail(Exception exception) {
            LOGGER.error("Command failed", exception);
            System.err.println("kafka-transfer: " + exception.getMessage());
            return 1;
        }
    }

    @Command(name = "send-packet", description = "Publish the supplied text as one packet.")
    public static class SendPacket extends Base {
        @Parameters(index = "0", arity = "1")
        String text;

        @Override
        public Integer call() {
            try {
                Packets.send(settings(), text);
                return 0;
            } catch (Exception exception) {
                return fail(exception);
            }
        }
    }

    @Command(
            name = "receive-packet",
            description = "Wait for a packet whose content exactly matches the supplied text.")
    public static class ReceivePacket extends Base {
        @Parameters(index = "0", arity = "1")
        String text;

        @Override
        public Integer call() {
            try {
                Packets.receive(settings(), text, System.out);
                return 0;
            } catch (Exception exception) {
                return fail(exception);
            }
        }
    }

    @Command(name = "send-file", description = "Transfer a file as ordered binary chunks.")
    public static class SendFile extends Base {
        @Parameters(index = "0", arity = "1")
        String path;

        @Override
        public Integer call() {
            try {
                FileTransfer.send(settings(), Path.of(path));
                return 0;
            } catch (Exception exception) {
                return fail(exception);
            }
        }
    }

    @Command(
            name = "receive-file",
            description = "Wait for a file with the supplied basename and stream its bytes to stdout.")
    public static class ReceiveFile extends Base {
        @Parameters(index = "0", arity = "1")
        String name;

        @Override
        public Integer call() {
            try {
                FileTransfer.receive(settings(), name, System.out);
                return 0;
            } catch (Exception exception) {
                return fail(exception);
            }
        }
    }
}

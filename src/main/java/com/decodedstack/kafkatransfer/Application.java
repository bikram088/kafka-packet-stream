package com.decodedstack.kafkatransfer;

import com.decodedstack.kafkatransfer.cli.Commands;
import picocli.CommandLine;

public final class Application {
    public static void main(String[] args) {
        setPropertyFromEnvironment("logback.configurationFile", "KAFKA_TRANSFER_LOGBACK_CONFIG", "logback.xml");
        setPropertyFromEnvironment("kafka.transfer.log.dir", "KAFKA_PACKET_LOG_DIR", "logs");
        setPropertyFromEnvironment(
                "kafka.transfer.temp.dir", "KAFKA_PACKET_TEMP_DIR", System.getProperty("java.io.tmpdir"));
        int code = new CommandLine(new Commands.Root()).execute(args);
        System.exit(code);
    }

    private static void setPropertyFromEnvironment(String property, String variable, String fallback) {
        if (System.getProperty(property) != null) {
            return;
        }
        String value = System.getenv(variable);
        System.setProperty(property, value == null || value.isBlank() ? fallback : value);
    }
}

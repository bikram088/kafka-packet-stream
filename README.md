# Kafka Packet Utility

Send packets and files through Kafka.

## Run tests

Run the JUnit tests from the project directory:

```sh
mvn test
```

Broker-backed integration tests require an available Kafka broker. They create and delete
two uniquely named test topics, so the configured Kafka identity needs topic create/delete
permissions. Run them with:

```sh
KAFKA_TEST_BOOTSTRAP_SERVERS=localhost:9092 \
  mvn -Dtest=KafkaTransferIntegrationTest test
```

Without `KAFKA_TEST_BOOTSTRAP_SERVERS`, Maven skips these integration tests.

## Build platform bundles

Run from the project directory. The default build produces the RHEL tarball:

```sh
mvn package
```

To build the Windows ZIP instead, select the `windows` profile:

```sh
mvn package -Pwindows
```

To build both platform bundles in one Maven run:

```sh
mvn package -Prhel,windows
```

To build the GraalVM native executable and its self-contained bundle, run this on the
target operating system and CPU architecture:

```sh
mvn -Pnative package
```

This creates `target/kafka-transfer-0.1.0-SNAPSHOT-native.tar.gz`. Native binaries are
platform-specific: build this archive on compatible Linux for RHEL deployment. A bundle
built on macOS or Windows will not run on RHEL.

The artifacts are:

```text
target/kafka-transfer-0.1.0-SNAPSHOT-rhel.tar.gz
target/kafka-transfer-0.1.0-SNAPSHOT-windows.zip
```

The default RHEL build also extracts the tarball under `target/rhel-bundle/kafka-transfer/`
for inspection or copying. Both bundles include the shaded application JAR and configuration;
the Windows bundle contains a `.bat` launcher. Java 21 or newer must be installed on the
target system.

## Install and run on RHEL

Install Java 21 or newer. Maven is not needed on the server. Copy the tarball to the
server and extract it under `/opt/kafka-transfer`:

```sh
sudo mkdir -p /opt/kafka-transfer
sudo tar -xzf kafka-transfer-0.1.0-SNAPSHOT-rhel.tar.gz \
  --strip-components=1 -C /opt/kafka-transfer
```

Edit `/opt/kafka-transfer/conf/application.yml` with the Kafka broker and topic settings.
To use a different config location, edit
`/opt/kafka-transfer/conf/kafka-transfer.env` and add this line:

```sh
export KAFKA_TRANSFER_CONFIG=/etc/kafka-transfer/application.yml
```

The launcher loads this file automatically on every invocation, so the application script
does not need to repeat the config path. This file uses shell syntax; only trusted
administrators should be able to edit it.
The service account needs read access to the installation and write access to the log
directory and temporary directory (`/tmp` by default).

Call the utility by its full path from any working directory:

```sh
/opt/kafka-transfer/bin/kafka-packet.sh send-packet "test"
/opt/kafka-transfer/bin/kafka-packet.sh receive-packet "test"
/opt/kafka-transfer/bin/kafka-packet.sh send-file /data/input.txt
/opt/kafka-transfer/bin/kafka-packet.sh receive-file input.txt
```

File contents are written to stdout, so they can be piped into the next process. Send a
file first and receive it later; the receiver resumes from its saved offset for that
filename. Receives wait up to five minutes by default. The timeout, file size limit, and
chunk size are configurable in `conf/application.yml`.

## Matching and delivery limits

No round ID is required. Packets are matched by exact text and files by basename; repeated
matches are consumed in Kafka order. A previously sent but not yet received identical
packet or same-named file can therefore be received first. Run only one sender at a time
and one receiver at a time for each matching packet text or file basename. Kafka ordering
is per partition.

Keep Kafka topic retention and consumer offset retention longer than the maximum delay
between sending and receiving. Kafka may discard expired consumer offsets; after that,
the utility treats the consumer as new and starts at the current topic end. Output is
written before its offset is committed, so a commit failure can cause the same data to be
printed again on a retry.

## Logs and configuration

Logs are written to `logs/kafka-packet.log` under the bundle directory by default. They
rotate at 20 MB; compressed archives are kept for 14 days, up to 1 GB total. Set
`KAFKA_PACKET_LOG_DIR` to change the log directory. Edit `conf/application.yml` for
Kafka settings, or set `KAFKA_TRANSFER_CONFIG` to use another config file. Received files
are staged in the OS temporary directory, verified with SHA-256, streamed to stdout, then
removed. Set `KAFKA_PACKET_TEMP_DIR` to choose another temporary directory.

For secured Kafka clusters, set `kafka.security.protocol` and add client options under
`kafka.client.properties`. Reference secrets with an environment variable, for example
`sasl.jaas.config: "${KAFKA_SASL_JAAS_CONFIG}"`; export that variable for the process.

For a RHEL native deployment, build the native archive on compatible Linux and extract it
under `/opt/kafka-transfer`:

```sh
sudo mkdir -p /opt/kafka-transfer
sudo tar -xzf kafka-transfer-0.1.0-SNAPSHOT-native.tar.gz \
  --strip-components=1 -C /opt/kafka-transfer
```

Edit `/opt/kafka-transfer/conf/application.yml` with the Kafka settings. To use a separate
config path, set it once in `/opt/kafka-transfer/conf/kafka-transfer.env`. Run the same
`/opt/kafka-transfer/bin/kafka-packet.sh` commands shown above. This bundle includes the
executable, launcher, and config files; Java is not needed at runtime.

On the RHEL installation shown above, the default log directory is
`/opt/kafka-transfer/logs`.

## Install and run on Windows

Extract the Windows ZIP, for example to `C:\kafka-transfer`, then edit
`C:\kafka-transfer\conf\application.yml` with your Kafka settings. Run the `.bat`
launcher from Command Prompt:

```bat
C:\kafka-transfer\bin\kafka-packet.bat send-packet "test"
C:\kafka-transfer\bin\kafka-packet.bat receive-packet "test"
C:\kafka-transfer\bin\kafka-packet.bat send-file C:\data\input.txt
C:\kafka-transfer\bin\kafka-packet.bat receive-file input.txt
```

The launcher accepts the same `KAFKA_TRANSFER_CONFIG`, `KAFKA_PACKET_LOG_DIR`, and
`KAFKA_PACKET_TEMP_DIR` environment variables as the Linux launcher. Set `JAVA_HOME` or
make Java available on `PATH`.

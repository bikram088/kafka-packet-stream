#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
cd "$SCRIPT_DIR"

BOOTSTRAP_SERVERS=${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}
RUN_ID="$(date +%Y%m%d%H%M%S)-$$"
TEMP_DIR=$(mktemp -d "${TMPDIR:-/tmp}/kafka-premock.XXXXXX")
receiver_pid=""

cleanup() {
    if [[ -n "$receiver_pid" ]] && kill -0 "$receiver_pid" 2>/dev/null; then
        kill "$receiver_pid" 2>/dev/null || true
        wait "$receiver_pid" 2>/dev/null || true
    fi
    rm -rf "$TEMP_DIR"
}
trap cleanup EXIT

if [[ ! -f target/kafka-transfer-0.1.0-SNAPSHOT.jar ]]; then
    printf 'Building the utility JAR...\n'
    mvn -q -DskipTests package
fi

kafka-topics --bootstrap-server "$BOOTSTRAP_SERVERS" --list >/dev/null
kafka-topics --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --create --if-not-exists --topic packet-transfer --partitions 1 --replication-factor 1
kafka-topics --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --create --if-not-exists --topic file-transfer --partitions 1 --replication-factor 1

for round in 1 2; do
    printf '\n=== Premock round %s ===\n' "$round"

    packet="premock-${RUN_ID}-round-${round}"
    printf 'Sending packet: %s\n' "$packet"
    ./kafka-packet.sh send-packet "$packet"
    received_packet=$(./kafka-packet.sh receive-packet "$packet")
    if [[ "$received_packet" != "$packet" ]]; then
        printf 'Packet mismatch: expected %s, got %s\n' "$packet" "$received_packet" >&2
        exit 1
    fi
    printf 'Packet round-trip succeeded.\n'

    file_name="premock-${RUN_ID}-round-${round}.txt"
    source_file="$TEMP_DIR/$file_name"
    downstream_file="$TEMP_DIR/forwarded-$file_name"
    receiver_log="$TEMP_DIR/receiver-$round.log"

    {
        printf 'Premock round %s\r\n\tIndented header\r\n\r\n' "$round"
        for ((line = 1; line <= 40000; line++)); do
            printf 'line=%06d\tvalue=sample-data\r\n\r\n' "$line"
        done
    } > "$source_file"

    printf 'Starting file receiver and mock downstream process...\n'
    KAFKA_PACKET_LOG_LEVEL=info ./kafka-packet.sh receive-file "$file_name" \
        2>"$receiver_log" | ./test/mock-downstream.sh "$downstream_file" &
    receiver_pid=$!

    ready=0
    for ((attempt = 0; attempt < 200; attempt++)); do
        if grep -Fq "Listening for file '$file_name'" "$receiver_log"; then
            ready=1
            break
        fi
        if ! kill -0 "$receiver_pid" 2>/dev/null; then
            cat "$receiver_log" >&2
            printf 'File receiver exited before becoming ready.\n' >&2
            exit 1
        fi
        sleep 0.1
    done
    if [[ "$ready" -ne 1 ]]; then
        cat "$receiver_log" >&2
        printf 'Timed out waiting for the file receiver to become ready.\n' >&2
        exit 1
    fi

    printf 'Sending file: %s\n' "$file_name"
    ./kafka-packet.sh send-file "$source_file"
    wait "$receiver_pid"
    receiver_pid=""

    if ! cmp -s "$source_file" "$downstream_file"; then
        printf 'File content mismatch in round %s.\n' "$round" >&2
        exit 1
    fi
    printf 'File reached the mock downstream process with bytes unchanged.\n'
done

printf '\nPremock demo completed successfully.\n'

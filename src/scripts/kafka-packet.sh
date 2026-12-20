#!/bin/sh

set -eu

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
if [ -d "$SCRIPT_DIR/../conf" ]; then
    APP_HOME=$(CDPATH= cd -- "$SCRIPT_DIR/.." && pwd)
else
    APP_HOME=$(CDPATH= cd -- "$SCRIPT_DIR/../.." && pwd)
fi

ENV_FILE=${KAFKA_TRANSFER_ENV_FILE:-"$APP_HOME/conf/kafka-transfer.env"}
if [ -f "$ENV_FILE" ]; then
    if [ ! -r "$ENV_FILE" ]; then
        printf 'Environment file is not readable: %s\n' "$ENV_FILE" >&2
        exit 1
    fi
    . "$ENV_FILE"
fi

if [ -z "${KAFKA_TRANSFER_CONFIG:-}" ]; then
    if [ -f "$APP_HOME/conf/application.yml" ]; then
        KAFKA_TRANSFER_CONFIG="$APP_HOME/conf/application.yml"
    else
        KAFKA_TRANSFER_CONFIG="$APP_HOME/src/main/resources/application.yml"
    fi
fi
export KAFKA_TRANSFER_CONFIG

LOGBACK_CONFIG=${KAFKA_TRANSFER_LOGBACK_CONFIG:-}
if [ -z "$LOGBACK_CONFIG" ]; then
    if [ -f "$APP_HOME/conf/logback.xml" ]; then
        LOGBACK_CONFIG="$APP_HOME/conf/logback.xml"
    elif [ -f "$APP_HOME/src/main/resources/logback.xml" ]; then
        LOGBACK_CONFIG="$APP_HOME/src/main/resources/logback.xml"
    fi
fi
if [ -n "$LOGBACK_CONFIG" ]; then
    export KAFKA_TRANSFER_LOGBACK_CONFIG="$LOGBACK_CONFIG"
fi

LOG_DIR=${KAFKA_PACKET_LOG_DIR:-"$APP_HOME/logs"}
mkdir -p "$LOG_DIR"
export KAFKA_PACKET_LOG_DIR="$LOG_DIR"
TEMP_DIR=${KAFKA_PACKET_TEMP_DIR:-${TMPDIR:-/tmp}}
export KAFKA_PACKET_TEMP_DIR="$TEMP_DIR"

NATIVE_BIN="$APP_HOME/bin/kafka-transfer"
if [ -x "$NATIVE_BIN" ]; then
    exec "$NATIVE_BIN" "$@"
fi

JAR=
for candidate in "$APP_HOME"/lib/kafka-transfer-*.jar \
        "$APP_HOME"/target/kafka-transfer-*.jar; do
    if [ -f "$candidate" ]; then
        JAR="$candidate"
        break
    fi
done
if [ -z "$JAR" ]; then
    printf 'Application JAR not found under %s/lib or %s/target\n' "$APP_HOME" "$APP_HOME" >&2
    exit 1
fi

CONFIG=$KAFKA_TRANSFER_CONFIG
if [ ! -r "$CONFIG" ]; then
    printf 'Configuration file is not readable: %s\n' "$CONFIG" >&2
    exit 1
fi

JAVA_BIN=java
if [ -n "${JAVA_HOME:-}" ]; then
    JAVA_BIN="$JAVA_HOME/bin/java"
fi
if [ ! -x "$JAVA_BIN" ]; then
    printf 'Java executable not found: %s\n' "$JAVA_BIN" >&2
    exit 1
fi

if [ -f "$APP_HOME/conf/logback.xml" ]; then
    exec "$JAVA_BIN" \
        "-Dkafka.transfer.config=$CONFIG" \
        "-Dkafka.transfer.log.dir=$LOG_DIR" \
        "-Dkafka.transfer.temp.dir=$TEMP_DIR" \
        "-Dlogback.configurationFile=$APP_HOME/conf/logback.xml" \
        -jar "$JAR" "$@"
fi
exec "$JAVA_BIN" \
    "-Dkafka.transfer.config=$CONFIG" \
    "-Dkafka.transfer.log.dir=$LOG_DIR" \
    "-Dkafka.transfer.temp.dir=$TEMP_DIR" \
    -jar "$JAR" "$@"

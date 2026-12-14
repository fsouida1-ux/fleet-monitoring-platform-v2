#!/bin/sh
# ============================================================
# Initialize and validate Kafka topics.
# Fleet Monitoring V2 - S1.02
# ============================================================

set -eu

BOOTSTRAP="kafka:19092"
KAFKA_TOPICS="/opt/kafka/bin/kafka-topics.sh"
KAFKA_CONFIGS="/opt/kafka/bin/kafka-configs.sh"

PARTITIONS=3
REPLICATION_FACTOR=1

ORDERS_RETENTION_MS=604800000
GPS_RETENTION_MS=259200000
GPS_LEGACY_RETENTION_MS=172800000


fail() {
    echo "[ERROR] $*" >&2
    exit 1
}


describe_topic() {
    "$KAFKA_TOPICS" \
        --bootstrap-server "$BOOTSTRAP" \
        --describe \
        --topic "$1"
}


validate_structure() {
    topic="$1"
    description="$2"

    if ! printf '%s\n' "$description" | awk \
        -v partitions="$PARTITIONS" \
        -v replication="$REPLICATION_FACTOR" '
        /PartitionCount:/ && /ReplicationFactor:/ {
            for (i = 1; i <= NF; i++) {
                if ($i == "PartitionCount:") {
                    p = $(i + 1)
                }
                if ($i == "ReplicationFactor:") {
                    r = $(i + 1)
                }
            }

            if (p == partitions && r == replication) {
                valid = 1
            }
        }

        END {
            exit(valid ? 0 : 1)
        }
    '; then
        fail "$topic: expected $PARTITIONS partitions and replication factor $REPLICATION_FACTOR"
    fi
}


extract_retention() {
    printf '%s\n' "$1" | awk '
        /PartitionCount:/ && /Configs:/ {
            count = split($0, fields, /[[:space:],]+/)

            for (i = 1; i <= count; i++) {
                if (fields[i] ~ /^retention[.]ms=/) {
                    sub(/^retention[.]ms=/, "", fields[i])
                    print fields[i]
                    exit
                }
            }
        }
    '
}


ensure_topic() {
    topic="$1"
    expected_retention="$2"

    echo "[INFO] Initializing $topic..."

    "$KAFKA_TOPICS" \
        --bootstrap-server "$BOOTSTRAP" \
        --create --if-not-exists \
        --topic "$topic" \
        --partitions "$PARTITIONS" \
        --replication-factor "$REPLICATION_FACTOR" \
        --config "retention.ms=$expected_retention"

    description=$(describe_topic "$topic")

    validate_structure "$topic" "$description"

    current_retention=$(extract_retention "$description")

    if [ "$topic" = "gps-events" ] &&
       [ "$current_retention" = "$GPS_LEGACY_RETENTION_MS" ]; then

        echo "[INFO] Migrating gps-events retention from 2 to 3 days..."

        "$KAFKA_CONFIGS" \
            --bootstrap-server "$BOOTSTRAP" \
            --entity-type topics \
            --entity-name "$topic" \
            --alter \
            --add-config "retention.ms=$expected_retention"

        # Verify the configuration after the update.
        description=$(describe_topic "$topic")
        validate_structure "$topic" "$description"

        current_retention=$(extract_retention "$description")
    fi

    if [ "$current_retention" != "$expected_retention" ]; then
        fail "$topic: expected retention.ms=$expected_retention, got ${current_retention:-missing}"
    fi

    echo "[OK] $topic: partitions=$PARTITIONS, replication=$REPLICATION_FACTOR, retention.ms=$current_retention"
}


ensure_topic "orders-events" "$ORDERS_RETENTION_MS"
ensure_topic "gps-events" "$GPS_RETENTION_MS"

echo "[OK] All required Kafka topics are ready."

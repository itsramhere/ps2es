#!/usr/bin/env bash
# Creates the topics and the newer tables, registers the connector and waits until it is
# streaming. Safe to run any number of times.
set -euo pipefail

cd "$(dirname "$0")"

TOPIC=cdc.public.products
CHANGE_TOPICS=("$TOPIC" cdc.public.categories cdc.public.brands)
PARTITIONS=6
DLQ_TOPIC=$TOPIC.dlq
HEARTBEAT_TOPIC=__debezium-heartbeat.cdc
CONNECTOR=products-connector
SLOT=debezium_products
CONNECT_URL="http://127.0.0.1:${CONNECT_PORT:-8083}"
TIMEOUT_SECONDS=120

compose() { docker compose -f docker-compose.yml "$@"; }
kafka_configs() { compose exec -T kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:19092 "$@"; }
kafka_topics() { compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 "$@"; }

# The topics are created here, not by auto-creation, so the partition count is
# fixed before the first event. Changing it later would move keys between
# partitions and break per-row ordering.
for topic in "${CHANGE_TOPICS[@]}"; do
    kafka_topics --create --if-not-exists --topic "$topic" --partitions "$PARTITIONS" --replication-factor 1
    actual=$(kafka_topics --describe --topic "$topic" | grep -o 'PartitionCount: [0-9]*' | awk '{print $2}')
    if [[ "$actual" != "$PARTITIONS" ]]; then
        echo "topic $topic has $actual partitions, want $PARTITIONS; run 'make clean'" >&2
        exit 1
    fi

    # Events are kept for ever: an indexer without offsets fills its index by
    # replaying the whole topic, so an expired event would be a missing change.
    # The same holds for a fanout that was away for long.
    kafka_configs --alter --topic "$topic" --add-config retention.ms=-1
done

# A dead letter is a whole event plus headers, so it may be larger than the
# largest event.
kafka_topics --create --if-not-exists --topic "$DLQ_TOPIC" --partitions 1 --replication-factor 1
kafka_configs --alter --topic "$DLQ_TOPIC" --add-config retention.ms=-1,max.message.bytes=2097152

# Debezium sends its heartbeats to a topic of its own, never to the change topic.
# Nobody reads them.
kafka_topics --create --if-not-exists --topic "$HEARTBEAT_TOPIC" --partitions 1 --replication-factor 1
kafka_configs --alter --topic "$HEARTBEAT_TOPIC" --add-config retention.ms=3600000,segment.ms=3600000

for migration in ../migrations/002_heartbeat.sql ../migrations/003_categories_brands.sql; do
    compose exec -T postgres psql -U postgres -d catalog -q -v ON_ERROR_STOP=1 <"$migration"
done

# PUT creates the connector or updates it in place.
curl -fsS -X PUT -H 'Content-Type: application/json' \
    --data @connector.json "$CONNECT_URL/connectors/$CONNECTOR/config" >/dev/null

is_running() {
    curl -fsS "$CONNECT_URL/connectors/$CONNECTOR/status" 2>/dev/null |
        jq -e '.connector.state == "RUNNING" and (.tasks | length > 0) and all(.tasks[]; .state == "RUNNING")' >/dev/null
}

# A RUNNING task may still be starting up. An active replication slot shows that
# it is really reading from Postgres.
is_streaming() {
    [[ "$(compose exec -T postgres psql -U postgres -d catalog -tAc \
        "SELECT active FROM pg_replication_slots WHERE slot_name = '$SLOT'")" == "t" ]]
}

# Restart anything that failed earlier, for example while Postgres was down.
curl -fsS -X POST "$CONNECT_URL/connectors/$CONNECTOR/restart?includeTasks=true&onlyFailed=true" >/dev/null 2>&1 || true

deadline=$((SECONDS + TIMEOUT_SECONDS))
until is_running && is_streaming; do
    if ((SECONDS >= deadline)); then
        echo "connector not streaming after ${TIMEOUT_SECONDS}s:" >&2
        curl -sS "$CONNECT_URL/connectors/$CONNECTOR/status" >&2 || true
        echo >&2
        exit 1
    fi
    sleep 2
done
echo "connector $CONNECTOR is RUNNING and streaming into ${CHANGE_TOPICS[*]} ($PARTITIONS partitions each)"

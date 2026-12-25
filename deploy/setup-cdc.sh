#!/usr/bin/env bash
# Creates the topics and the newer tables, registers the connector and waits until it is
# streaming. Safe to run any number of times.
#
# With --recover it also replaces a replication slot that is lost or missing. The changes
# in between never reach Kafka, so the reconciler has to repair the index afterwards.
# "make recover" does both. If it stops at any point, run it again.
set -euo pipefail

RECOVER=
case "$*" in
"") ;;
--recover) RECOVER=1 ;;
*)
    echo "usage: $0 [--recover]" >&2
    exit 2
    ;;
esac

cd "$(dirname "$0")"

TOPIC=cdc.public.products
CHANGE_TOPICS=("$TOPIC" cdc.public.categories cdc.public.brands)
PARTITIONS=6
DLQ_TOPIC=$TOPIC.dlq
HEARTBEAT_TOPIC=__debezium-heartbeat.cdc
CONNECTOR=products-connector
SLOT=debezium_products
TIMEOUT_SECONDS=120
DAY_MS=86400000
DLQ_RETENTION_DAYS=${DLQ_RETENTION_DAYS:-30}

export COMPOSE_FILE="${COMPOSE_FILE:-$PWD/docker-compose.yml}"
compose() { docker compose "$@"; }
kafka_tool() { compose exec -T kafka "/opt/kafka/bin/$1" --bootstrap-server localhost:19092 --command-config /etc/kafka/client.properties "${@:2}"; }
kafka_configs() { kafka_tool kafka-configs.sh "$@"; }
kafka_topics() { kafka_tool kafka-topics.sh "$@"; }
postgres() { compose exec -T -u postgres postgres psql -d catalog -v ON_ERROR_STOP=1 "$@"; }

# Kafka Connect knows no logins, so in the secure stack only its own container reaches it.
if [[ -n "${SECURE:-}" ]]; then
    CONNECT_URL=http://127.0.0.1:8083
    connect_curl() { compose exec -T connect curl "$@"; }
    connector_settings() { jq -s 'add' connector.json connector.secure.json; }
else
    CONNECT_URL="http://127.0.0.1:${CONNECT_PORT:-8083}"
    connect_curl() { curl "$@"; }
    connector_settings() { cat connector.json; }
fi

# good, lost if Postgres has dropped log that Debezium had not read, or missing.
slot_state() {
    postgres -tAc "SELECT coalesce((SELECT CASE wal_status WHEN 'lost' THEN 'lost' ELSE 'good' END
        FROM pg_replication_slots WHERE slot_name = '$SLOT'), 'missing')"
}

# connector METHOD PATH [CURL OPTION...] sends one request about the connector.
connector() { connect_curl -fsS -X "$1" "$CONNECT_URL/connectors/$CONNECTOR/$2" "${@:3}"; }

# about PATH prints what Connect says about the connector, {} if there is none.
about() {
    local answer
    answer=$(connect_curl -sS -w '\n%{http_code}' "$CONNECT_URL/connectors/$CONNECTOR/$1") || return
    case "${answer##*$'\n'}" in
    200) echo "${answer%$'\n'*}" ;;
    404) echo '{}' ;;
    *)
        echo "Kafka Connect, $1 of $CONNECTOR: $answer" >&2
        return 1
        ;;
    esac
}
connector_state() { about status | jq -r '.connector.state // "missing"'; }
offset_count() { about offsets | jq '.offsets // [] | length'; }
snapshot_mode() { about config | jq -r '."snapshot.mode" // "none"'; }

# configure takes the settings from its input. It creates the connector or updates it in
# place. A stopped one stays stopped.
configure() { connector PUT config -H 'Content-Type: application/json' --data @- >/dev/null; }

# Also restarts what failed earlier, for example while Postgres was down.
start_connector() {
    connector PUT resume
    connector POST 'restart?includeTasks=true&onlyFailed=true' >/dev/null 2>&1 || true
}

is_running() {
    about status 2>/dev/null |
        jq -e '.connector.state == "RUNNING" and (.tasks | length > 0) and all(.tasks[]; .state == "RUNNING")' >/dev/null
}

# A RUNNING task may still be starting up. An active replication slot shows that
# it is really reading from Postgres.
is_streaming() {
    is_running && [[ "$(postgres -tAc \
        "SELECT active FROM pg_replication_slots WHERE slot_name = '$SLOT'")" == "t" ]]
}

has_streamed() { is_streaming && [[ "$(offset_count)" -gt 0 ]]; }

is_stopped() { about status | jq -e '.connector.state == "STOPPED" and .tasks == []' >/dev/null; }

# Postgres refuses to drop a slot whose reader it still believes to be there.
drop_slot() {
    postgres -tAc "SELECT pg_drop_replication_slot(slot_name)
        FROM pg_replication_slots WHERE slot_name = '$SLOT' AND NOT active" >/dev/null &&
        [[ "$(slot_state)" == missing ]]
}

# wait_until WHAT COMMAND repeats the command until it succeeds.
wait_until() {
    local deadline=$((SECONDS + TIMEOUT_SECONDS))
    until "$2"; do
        if ((SECONDS >= deadline)); then
            echo "$1: not after ${TIMEOUT_SECONDS}s. The connector's status:" >&2
            connector GET status >&2 || true
            echo >&2
            return 1
        fi
        sleep 1
    done
}

stop_connector() {
    connector PUT stop
    wait_until "connector stopped" is_stopped
}

# replace_slot leaves a connector that makes its own new slot and reads on from there.
# Copying the tables first ("initial") would be of no use: a copied row has version 1 and
# replaces no document. Debezium refuses to start with offsets from before its slot.
replace_slot() {
    local state
    state=$(connector_state)
    if [[ "$state" != missing ]]; then
        stop_connector
    fi
    wait_until "slot $SLOT dropped" drop_slot
    if [[ "$state" != missing ]]; then
        connector DELETE offsets >/dev/null
    fi
    connector_settings | jq '."snapshot.mode" = "no_data"' | configure
}

# Going on would hide that changes are missing. A first start has neither slot nor offsets.
slot=$(slot_state)
if [[ -z "$RECOVER" ]]; then
    state=$(connector_state)
    offsets=$(offset_count)
    mode=$(snapshot_mode)
    if [[ "$slot" == lost || "$slot" == missing && "$offsets" -gt 0 || "$state" == STOPPED || "$mode" == no_data ]]; then
        echo "replication slot $SLOT is $slot, and connector $CONNECTOR is $state with snapshot.mode=$mode." >&2
        echo "Changes can be missing from Elasticsearch. Start an indexer and run 'make recover', which deletes no data." >&2
        exit 1
    fi
fi

# The topics are created here, not by auto-creation, so the partition count is
# fixed before the first event. Changing it later would move keys between
# partitions and break per-row ordering. The number of copies is the brokers' default:
# one, or three in the cluster.
for topic in "${CHANGE_TOPICS[@]}"; do
    kafka_topics --create --if-not-exists --topic "$topic" --partitions "$PARTITIONS"
    actual=$(kafka_topics --describe --topic "$topic" | grep -o 'PartitionCount: [0-9]*' | awk '{print $2}')
    if [[ "$actual" != "$PARTITIONS" ]]; then
        echo "topic $topic has $actual partitions, want $PARTITIONS; run 'make clean'" >&2
        exit 1
    fi

    # No event expires, because an indexer without offsets fills its index by replaying
    # the topic, and a fanout may be away for long. But of each row only the latest event is
    # kept, once the others are a day old. It holds the whole row, and a delete is an
    # event too, so that is enough. Kafka never removes from the file it writes to, so it
    # begins a new one every day.
    kafka_configs --alter --topic "$topic" \
        --add-config cleanup.policy=compact,min.compaction.lag.ms="$DAY_MS",segment.ms="$DAY_MS"
done

# A dead letter is a whole event plus headers, so it may be larger than the
# largest event.
kafka_topics --create --if-not-exists --topic "$DLQ_TOPIC" --partitions 1
kafka_configs --alter --topic "$DLQ_TOPIC" \
    --add-config retention.ms=$((DLQ_RETENTION_DAYS * DAY_MS)),max.message.bytes=2097152

# Debezium sends its heartbeats to a topic of its own, never to the change topic.
# Nobody reads them.
kafka_topics --create --if-not-exists --topic "$HEARTBEAT_TOPIC" --partitions 1
kafka_configs --alter --topic "$HEARTBEAT_TOPIC" --add-config retention.ms=3600000,segment.ms=3600000

for migration in ../migrations/002_heartbeat.sql ../migrations/003_categories_brands.sql; do
    postgres -q <"$migration"
done

if [[ -n "${SECURE:-}" ]]; then
    {
        for account in postgres connect indexer fanout reconciler reindexer monitoring backup; do
            echo "\\set $account '$(<"secrets/passwords/postgres-$account")'"
        done
        cat postgres/accounts.sql
    } | postgres -q
fi

if [[ -n "$RECOVER" ]]; then
    if [[ "$slot" != good ]]; then
        echo "replication slot $SLOT is $slot, replacing it"
        replace_slot
    fi
    # Also true if an earlier recovery ended here. With connector.json but no offsets,
    # Debezium would copy the tables. The stop makes sure that the task seen below is
    # not the one with the old settings.
    mode=$(snapshot_mode)
    if [[ "$mode" == no_data ]]; then
        start_connector
        wait_until "streaming from a new slot, which first waits for open transactions to end" has_streamed
        stop_connector
    fi
fi

connector_settings | configure
start_connector
wait_until "connector streaming" is_streaming
echo "connector $CONNECTOR is RUNNING and streaming into ${CHANGE_TOPICS[*]} ($PARTITIONS partitions each)"

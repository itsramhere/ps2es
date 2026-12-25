#!/usr/bin/env bash
# Replaces every container by one of the present version, with the present certificates: "make
# roll". In the cluster only one node of a kind is away at a time, and the next one waits until
# every copy is back, so searches and changes go on. If it stops at any point, run it again.
set -euo pipefail

cd "$(dirname "$0")"
compose() { docker compose "$@"; }
kafka_tool() { compose exec -T kafka "/opt/kafka/bin/$1" --bootstrap-server localhost:19092 --command-config /etc/kafka/client.properties "${@:2}"; }

nodes() { compose config --services | grep -E "^$1(-[0-9]+)?$" | sort; }

kafka_is_whole() { [[ -z "$(kafka_tool kafka-topics.sh --describe --under-replicated-partitions 2>&1)" ]]; }

elasticsearch_is_whole() {
    local count
    count=$(nodes elasticsearch | wc -l)
    # One node alone has no place for copies, and then Compose's own check is enough.
    ((count == 1)) || compose exec -T elasticsearch bash -c '
        if [[ -f config/certs/curlrc ]]; then login=(-K config/certs/curlrc) scheme=https; else login=() scheme=http; fi
        curl -fsS "${login[@]}" "$scheme://localhost:9200/_cluster/health?wait_for_status=green&wait_for_nodes='"$count"'&timeout=5s"' 2>/dev/null |
        grep -q '"timed_out":false'
}

wait_whole() {
    local deadline=$((SECONDS + 900))
    until "$1_is_whole"; do
        if ((SECONDS > deadline)); then
            echo "$1 still lacks copies, so no other node is taken away. Look at its log, then run this again." >&2
            return 1
        fi
        sleep 2
    done
}

replace() { compose up -d --no-deps --force-recreate --wait --wait-timeout 900 "$@"; }

if [[ -n "${SECURE:-}" ]]; then compose up --no-deps secrets; fi
for kind in kafka elasticsearch; do
    wait_whole "$kind"
    for node in $(nodes "$kind"); do
        echo "replacing $node"
        replace "$node"
        wait_whole "$kind"
    done
done
echo "replacing postgres and connect"
replace postgres
replace connect

# These read their certificates and passwords only when they start.
for program in fanout indexer indexer-next backup kafka-exporter postgres-exporter; do
    if [[ -n "$(compose ps -q "$program" 2>/dev/null)" ]]; then
        echo "replacing $program"
        replace "$program"
    fi
done

#!/usr/bin/env bash
# Runs in a container of its own before the others start, see secure.yml. Copies the secrets of
# each service from /from to /to, for the user that the service runs as.
set -euo pipefail

# give USER NAME...
give() {
    local user=$1 name
    for name in "${@:2}"; do
        mkdir -p "/to/$name"
        cp -r "/from/$name/." "/to/$name/"
        chown -R "$user" "/to/$name"
        chmod -R u=rwX,go= "/to/$name"
    done
}

give 999 postgres backup
give 1000 kafka kafka-2 kafka-3 elasticsearch elasticsearch-2 elasticsearch-3
give 1001 connect
give 65534 monitoring
give 65532 indexer fanout reconciler reindexer

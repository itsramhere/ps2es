#!/usr/bin/env bash
# Brings Postgres back to an earlier moment, and then everything behind it: "make restore".
#
# Postgres alone would not be enough. Its log position goes back too, and the indexer takes the
# position for the version of a document. Elasticsearch would refuse every new change of a row
# that it knows from before, without an error. The topics also hold changes that no longer
# exist. So they start anew, and a new index is built. Searches use the old index until then.
#
# With UPGRADE=1 ("make upgrade-postgres") the tables come from the data of an older version of
# Postgres instead of a backup. The log position starts anew there as well.
#
# If it stops at any point, run it again. It goes on where it stopped.
set -euo pipefail

cd "$(dirname "$0")"
STATE=$PWD/.restore
TIME=${TIME:-}
STEPS=8

compose() { docker compose "$@"; }
make_in() { "${MAKE:-make}" --no-print-directory -C .. "$@"; }
container() { compose run --rm --no-deps -T -u root --entrypoint bash postgres "$@"; }
in_postgres() { container /usr/local/bin/restore-data.sh "$@"; }
kafka_tool() { compose exec -T kafka "/opt/kafka/bin/$1" --bootstrap-server localhost:19092 --command-config /etc/kafka/client.properties "${@:2}"; }

if [[ -f "$STATE" ]]; then
    # shellcheck disable=SC1090
    source "$STATE"
    if [[ -n "$TIME" && "$TIME" != "$ASKED" ]]; then
        echo "A restore to '${ASKED:-the latest state}' has begun and not ended. Run 'make restore' to finish it." >&2
        echo "To begin another one instead, remove $STATE first." >&2
        exit 1
    fi
    echo "going on with the restore of $BACKUP"
elif [[ -n "${UPGRADE:-}" ]]; then
    if [[ -n "${SECURE:-}" ]]; then compose up --no-deps secrets >/dev/null 2>&1; fi
    # shellcheck disable=SC2016
    versions=$(container -c 'echo "$PG_MAJOR"; for f in /var/lib/postgresql/*/docker/PG_VERSION; do [[ -f "$f" ]] && cat "$f"; done | sort -n')
    NEW=$(head -1 <<<"$versions") OLD=$(tail -n +2 <<<"$versions" | tail -1)
    if [[ -z "$OLD" ]] || ((OLD >= NEW)); then
        echo "There is no data of an older Postgres than $NEW." >&2
        exit 1
    fi
    ASKED="" BACKUP="Postgres $OLD" TARGET="" ID=$(date -u +%Y%m%dt%H%M%Sz) DONE=0
    cat <<TEXT
This moves the database from Postgres $OLD to $NEW. The old data stays in the volume.
Stop whatever writes to the database first. Searches go on.
TEXT
    if [[ -z "${YES:-}" ]]; then
        read -rp "Type 'upgrade' to begin: " answer
        [[ "$answer" == upgrade ]] || exit 1
    fi
else
    compose up --no-deps secrets backup-dir >/dev/null 2>&1
    chosen=$(in_postgres choose "$TIME")
    { read -r BACKUP && read -r TARGET || true; } <<<"$chosen"
    ASKED=$TIME ID=$(date -u +%Y%m%dt%H%M%Sz) DONE=0
    cat <<TEXT
This replaces the database by its state ${TARGET:+at $TARGET}${TARGET:-at the end of the archived log}.
It starts from the backup $BACKUP.
Later changes are gone from the tables. The present data stays in the volume, in a directory of its own.
Stop whatever writes to the database first.
TEXT
    if [[ -z "${YES:-}" ]]; then
        read -rp "Type 'restore' to begin: " answer
        [[ "$answer" == restore ]] || exit 1
    fi
fi
INDEX=products_r$ID

save() {
    printf '%s=%q\n' ASKED "$ASKED" ID "$ID" BACKUP "$BACKUP" TARGET "$TARGET" DONE "$DONE" >"$STATE.tmp"
    mv "$STATE.tmp" "$STATE"
}

# step NUMBER WHAT COMMAND... runs the command unless an earlier try has finished it.
step() {
    if ((DONE >= $1)); then return; fi
    echo "step $1/$STEPS: $2"
    "${@:3}"
    DONE=$1
    save
}

stop_programs() { compose --profile '*' stop indexer indexer-next fanout backup connect; }

restore_postgres() {
    compose stop postgres
    if [[ "$BACKUP" == "Postgres "* ]]; then
        move_data "${BACKUP#Postgres }"
        return
    fi
    in_postgres apply "$ID" "$BACKUP" "$TARGET"
    compose up -d --no-deps postgres
    local recovering
    until recovering=$(compose exec -T -u postgres postgres psql -d catalog -tAc 'SELECT pg_is_in_recovery()' 2>/dev/null) && [[ "$recovering" == f ]]; do
        # Docker starts it again and again.
        if (($(docker inspect -f '{{.RestartCount}}' "$(compose ps -aq postgres)") > 2)); then
            compose logs --no-log-prefix --tail 30 postgres >&2
            echo "Postgres cannot restore this. If the log ends before TIME, remove $STATE and choose an earlier TIME, or none." >&2
            compose stop postgres
            return 1
        fi
        sleep 2
    done
}

# Safe to repeat: the dump stays until it is loaded, and it replaces the whole database.
move_data() {
    local volume
    volume=$(compose config --format json | jq -r '.volumes["postgres-data"].name')
    docker run --rm --network none --user root --entrypoint bash -v "$volume:/var/lib/postgresql" \
        -v "$PWD/postgres/dump.sh:/dump.sh:ro" "postgres:$1-bookworm" /dump.sh "$1"
    # The present container may have refused the old data, and would still count as unhealthy.
    compose up -d --no-deps --force-recreate --wait postgres
    compose exec -T -u postgres postgres bash -c '
        cd /var/lib/postgresql/upgrading 2>/dev/null || exit 0 # loaded by an earlier try
        psql -q -d postgres -f roles.sql 2>&1 | grep -v "already exists"
        psql -q -d postgres -v ON_ERROR_STOP=1 -f catalog.sql >/dev/null && vacuumdb --analyze-only -q -d catalog && rm -r /var/lib/postgresql/upgrading'
}

old_topics() { kafka_tool kafka-topics.sh --list | grep -E '^(cdc\.public\.|__debezium-heartbeat\.cdc$|connect-(configs|offsets|status)$)' || true; }
old_groups() { kafka_tool kafka-consumer-groups.sh --list | grep -E '^(indexer-|fanout$)' || true; }

reset_kafka() {
    local brokers topics groups group deadline=$((SECONDS + 180))
    mapfile -t brokers < <(compose config --services | grep -E '^kafka(-[0-9]+)?$')
    compose up -d --wait --no-deps "${brokers[@]}"
    while topics=$(old_topics) && groups=$(old_groups) && [[ -n "$topics$groups" ]]; do
        if ((SECONDS > deadline)); then
            echo "Kafka still has: $topics $groups" >&2
            return 1
        fi
        # A program that was killed counts as a member until its session ends.
        for group in $groups; do kafka_tool kafka-consumer-groups.sh --delete --group "$group" || true; done
        for topic in $topics; do kafka_tool kafka-topics.sh --delete --if-exists --topic "$topic" || true; done
        sleep 1
    done
}

use_index() {
    touch .env
    sed -i -E '/^INDEXER_(NEXT_)?INDEX=/d' .env
    echo "INDEXER_INDEX=$INDEX" >>.env
    make_in apps "INDEXER_INDEX=$INDEX" INDEXER_NEXT_INDEX=
}

save
make_in half-made
step 1 "stop the programs" stop_programs
step 2 "bring back the tables" restore_postgres
step 3 "remove the old topics and positions from Kafka" reset_kafka
step 4 "start the pipeline as on its first day" make_in up APPS=
step 5 "build the index $INDEX" make_in reindex "ARGS=build -index $INDEX"
step 6 "start the programs" use_index
step 7 "check the index and move searches to it" make_in reindex "ARGS=switch -index $INDEX"
# The backups from after TIME cannot be used any more. An upgraded Postgres gets its first one by itself.
if [[ "$BACKUP" != "Postgres "* ]]; then step 8 "back up the restored database" make_in backup; fi
rm "$STATE"
echo "Done. The programs now use $INDEX, see deploy/.env. Once you no longer need them, remove the old"
echo "index, and in the Postgres volume the old data: the directory that ends in .before-$ID, or"
echo "\"old\" after an upgrade."

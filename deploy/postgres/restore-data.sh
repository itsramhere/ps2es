#!/usr/bin/env bash
# Brings the data directory of Postgres back from a backup. Runs in a container of its own while
# Postgres is stopped, for restore.sh.
set -euo pipefail

# The directory around the data belongs to root, and nobody else could rename the data in it.
if [[ "$(id -u)" == 0 ]]; then
    mkdir -p "$(dirname "$PGDATA")"
    chown postgres "$(dirname "$PGDATA")"
    exec gosu postgres bash "$0" "$@"
fi

position() { echo $(((16#${1%/*} << 32) + 16#${1#*/})); }

# usable BACKUP fails if an earlier restore went back to before this backup. The log that is
# archived since then does not continue it. Each restore begins a new timeline and archives a file
# that says where it left the ones before.
usable() {
    local backup=$1 newest timeline end left
    newest=$(find "$(dirname "$(dirname "$backup")")/wal" -name '*.history.gz' 2>/dev/null | sort | tail -1)
    [[ -n "$newest" ]] || return 0
    read -r timeline end < <(sed -nE 's/.*"Timeline": ([0-9]+), .*"End-LSN": "([^"]+)".*/\1 \2/p' "$backup/backup_manifest" | tail -1)
    ((timeline != 16#$(basename "$newest" .history.gz))) || return 0
    left=$(gunzip -c "$newest" | awk -v t="$timeline" '$1 == t { print $2 }')
    [[ -n "$left" ]] && (($(position "$end") <= $(position "$left")))
}

# choose [TIME] prints the newest backup from before TIME, and TIME as Postgres wants it.
choose() {
    local limit=99999999T999999Z target="" name best="" best_name="" oldest=""
    if [[ -n "${1:-}" ]]; then
        target=$(date -u -d "$1" '+%Y-%m-%d %H:%M:%S.%6N+00')
        limit=$(date -u -d "$1" '+%Y%m%dT%H%M%SZ')
    fi
    for backup in /backup/*/base/*Z; do
        [[ -d "$backup" ]] || continue
        name=${backup##*/}
        if [[ -z "$oldest" || "$name" < "$oldest" ]]; then oldest=$name; fi
        if [[ "$name" > "$limit" || "$name" < "$best_name" ]]; then continue; fi
        usable "$backup" || continue
        best=$backup best_name=$name
    done
    if [[ -z "$best" ]]; then
        echo "no backup ${1:+from before $1 }in BACKUP_DIR; the oldest one is ${oldest:-missing}" >&2
        exit 1
    fi
    if [[ "$(<"$best/PG_VERSION")" != "$PG_MAJOR" ]]; then
        echo "$best was made by Postgres $(<"$best/PG_VERSION"), and this is $PG_MAJOR" >&2
        exit 1
    fi
    echo "${best#/backup/}"
    echo "$target"
}

# apply ID BACKUP [TARGET] can be repeated. The present data stays beside the restored.
apply() {
    local id=$1 backup=/backup/$2 target=${3:-} new=$PGDATA.restoring wal
    # An earlier try may still be copying.
    exec 9>"$(dirname "$PGDATA")/restore.lock"
    flock 9
    if [[ -f "$PGDATA/restore-id" && "$(<"$PGDATA/restore-id")" == "$id" ]]; then return; fi

    rm -rf "${new:?}"
    cp -r "$backup" "$new"
    chmod 700 "$new"
    # Settings of an earlier restore would add to these.
    sed -i -E '/^(restore_command|recovery_target)/d' "$new/postgresql.auto.conf"
    wal=$(dirname "$(dirname "$backup")")/wal
    {
        echo "restore_command = 'gunzip -c \"$wal/%f.gz\" > \"%p\"'"
        echo "recovery_target_action = 'promote'"
        if [[ -n "$target" ]]; then echo "recovery_target_time = '$target'"; fi
    } >>"$new/postgresql.auto.conf"
    touch "$new/recovery.signal"
    echo "$id" >"$new/restore-id"
    sync -f "$new"

    if [[ -d "$PGDATA" ]] && ! rmdir "$PGDATA" 2>/dev/null; then
        mv "$PGDATA" "$PGDATA.before-$id"
    fi
    mv "$new" "$PGDATA"
    sync -f "$PGDATA"
}

"$@"

#!/usr/bin/env bash
# dump.sh VERSION runs in a container of that older version of Postgres, while no server uses the
# data. Writes all accounts and the database to /var/lib/postgresql/upgrading, for restore.sh, and
# moves the data out of the way, because the new version refuses to start beside it.
set -euo pipefail
cd /var/lib/postgresql
data=$PWD/$1/docker
# The directory around the data belongs to root, and nobody else could move it.
if [[ "$(id -u)" == 0 ]]; then
    if [[ -d "$1" ]]; then chown postgres "$1"; fi
    exec gosu postgres bash "$0" "$@"
fi

# An earlier try that was killed can still be at work in its container.
exec 9>restore.lock
flock 9
if [[ -d "$data" ]]; then
    rm -rf upgrading upgrading.tmp
    mkdir upgrading.tmp
    # The old settings may ask for files that this container does not have.
    pg_ctl -D "$data" -w -t 600 -o "-c listen_addresses='' -c wal_level=logical -c max_replication_slots=20 -c archive_mode=off" start >&2
    # The new installation has this account already.
    pg_dumpall --roles-only | sed '/^CREATE ROLE postgres;$/d' >upgrading.tmp/roles.sql
    pg_dump --create --clean --if-exists --file upgrading.tmp/catalog.sql catalog
    pg_ctl -D "$data" -w -m fast stop >&2
    sync -f upgrading.tmp
    mv upgrading.tmp upgrading
    mkdir -p old
    mv "$1" "old/$1"
    sync -f old
fi

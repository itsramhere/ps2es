#!/usr/bin/env bash
# archive-wal.sh PATH NAME copies one file of the log to the backups, see archive.conf. Postgres
# removes its own copy once this has succeeded, so the file has to be on the other disk by then.
set -euo pipefail

system=$(pg_controldata "$PGDATA" | sed -n 's/^Database system identifier: *//p')
dir=/backup/$system/wal
to=$dir/$2.gz
mkdir -p "$dir"

# After a crash Postgres may send a file again. Another one of that name must never be replaced.
if [[ -e "$to" ]]; then
    gunzip -c "$to" | cmp - "$1"
    exit
fi
gzip -1 -c "$1" >"$to.tmp"
sync "$to.tmp"
mv "$to.tmp" "$to"
sync "$dir"

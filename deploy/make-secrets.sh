#!/usr/bin/env bash
# Creates what the secure stack ("make up SECURE=1") needs in deploy/secrets: two private
# certificate authorities, a certificate for every server and every Kafka client, and random
# passwords. It creates what is missing and never replaces a key or a password, so it is safe
# to repeat. To change a password, delete its file in deploy/secrets/passwords first.
#
# With --renew it also issues all certificates anew, for the same keys and with the same
# authorities, so old and new ones work side by side while the stack is restarted.
set -euo pipefail

RENEW=
case "$*" in
"") ;;
--renew) RENEW=1 ;;
*)
    echo "usage: $0 [--renew]" >&2
    exit 2
    ;;
esac

cd "$(dirname "$0")"
umask 077
mkdir -p secrets
cd secrets

CA_DAYS=3650
# Alerts begin 30 days before the end.
DAYS=397

ELASTICSEARCH_NODES=(elasticsearch elasticsearch-2 elasticsearch-3)
SERVERS=(postgres kafka kafka-2 kafka-3 "${ELASTICSEARCH_NODES[@]}")
# Each has the right to its own part of Kafka, see kafka/rules.txt.
KAFKA_CLIENTS=(admin connect indexer fanout reconciler reindexer monitoring)
POSTGRES_USERS=(postgres connect indexer fanout reconciler reindexer monitoring backup)
# These have the roles of the same name in elasticsearch-roles.yml. The admin may do anything.
ELASTICSEARCH_USERS=(admin indexer reconciler reindexer search monitoring)

# A file appears under its name only when it is whole.
new_key() { openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$1.tmp" 2>/dev/null && mv "$1.tmp" "$1"; }
new_password() { openssl rand -hex 24 >"$1.tmp" && mv "$1.tmp" "$1"; }

# authority NAME creates NAME.key and NAME.crt.
authority() {
    [[ -f "$1.key" ]] || new_key "$1.key"
    [[ -f "$1.crt" ]] && return
    openssl req -x509 -new -key "$1.key" -days "$CA_DAYS" -subj "/CN=elastic-sync $1" \
        -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" -out "$1.crt.tmp"
    mv "$1.crt.tmp" "$1.crt"
}

# certificate AUTHORITY DIR/NAME NAMES USAGE creates the key and the certificate DIR/NAME.
# The common name is DIR, which Kafka takes for the name of the user.
certificate() {
    local authority=$1 file=$2 names=$3 usage=$4 owner
    owner=$(dirname "$file")
    [[ -f "$file.key" ]] || new_key "$file.key"
    if [[ -z "$RENEW" && -f "$file.crt" ]]; then return; fi
    openssl req -new -key "$file.key" -subj "/CN=$owner" -out "$file.csr"
    openssl x509 -req -in "$file.csr" -CA "$authority.crt" -CAkey "$authority.key" -days "$DAYS" \
        -set_serial "0x$(openssl rand -hex 16)" -out "$file.crt.tmp" 2>/dev/null \
        -extfile <(printf '%s\n' "basicConstraints=CA:FALSE" "keyUsage=critical,digitalSignature" \
            "extendedKeyUsage=$usage" ${names:+"subjectAltName=$names"})
    rm "$file.csr"
    mv "$file.crt.tmp" "$file.crt"
}

# with_key DIR joins key and certificate into one file, as Kafka and its Java clients want it.
with_key() { cat "$1/tls.key" "$1/tls.crt" >"$1/tls.pem.tmp" && mv "$1/tls.pem.tmp" "$1/tls.pem"; }

authority ca
# Whoever has a certificate of this authority can join the Elasticsearch cluster, so no
# program gets one.
authority elasticsearch-nodes-ca

for server in "${SERVERS[@]}"; do
    mkdir -p "$server"
    cp ca.crt "$server/ca.crt"
    certificate ca "$server/tls" "DNS:$server,DNS:localhost,IP:127.0.0.1" serverAuth,clientAuth
done
for node in "${ELASTICSEARCH_NODES[@]}"; do
    cp elasticsearch-nodes-ca.crt "$node/nodes-ca.crt"
    certificate elasticsearch-nodes-ca "$node/nodes" "DNS:$node" serverAuth,clientAuth
done
for client in "${KAFKA_CLIENTS[@]}"; do
    mkdir -p "$client"
    cp ca.crt "$client/ca.crt"
    certificate ca "$client/tls" "" clientAuth
done
for java in kafka kafka-2 kafka-3 admin connect; do with_key "$java"; done

mkdir -p passwords backup
cp ca.crt backup/ca.crt
for user in "${POSTGRES_USERS[@]}"; do
    [[ -f "passwords/postgres-$user" ]] || new_password "passwords/postgres-$user"
    if [[ "$user" != postgres ]]; then
        echo "*:*:*:$user:$(<"passwords/postgres-$user")" >"$user/pgpass"
    fi
done
echo "*:*:*:postgres:$(<passwords/postgres-postgres)" >admin/pgpass
cp passwords/postgres-postgres postgres/password
echo "password=$(<passwords/postgres-connect)" >connect/postgres.properties
cp passwords/postgres-monitoring monitoring/postgres-password

for user in "${ELASTICSEARCH_USERS[@]}"; do
    mkdir -p "$user"
    [[ -f "passwords/elasticsearch-$user" ]] || new_password "passwords/elasticsearch-$user"
    cp "passwords/elasticsearch-$user" "$user/elasticsearch-password"
done

# Elasticsearch reads its users from files, and not from an index, so that it can check a
# login before any node holds data and while there is no master.
if [[ ! -f elasticsearch/users || -n "$(find passwords -name 'elasticsearch-*' -newer elasticsearch/users)" ]]; then
    image=$(COMPOSE_FILE=../docker-compose.yml docker compose config --images elasticsearch)
    for user in "${ELASTICSEARCH_USERS[@]}"; do
        role=$user
        if [[ "$user" == admin ]]; then role=superuser; fi
        echo "$user $role $(<"passwords/elasticsearch-$user")"
    done | docker run --rm -i -v "$PWD/../elasticsearch-roles.yml:/usr/share/elasticsearch/config/roles.yml:ro" \
        --entrypoint bash "$image" -c '
        while read -r user role password; do
            bin/elasticsearch-users useradd "$user" -r "$role" -p "$password" 2>/dev/null || exit
        done
        cat config/users && echo --- && cat config/users_roles' >elasticsearch-users.tmp
    sed '/^---$/,$d' elasticsearch-users.tmp >elasticsearch/users.tmp
    sed '1,/^---$/d' elasticsearch-users.tmp >elasticsearch/users_roles
    rm elasticsearch-users.tmp
    mv elasticsearch/users.tmp elasticsearch/users
fi
# For the check of each node's own health.
printf '%s\n' 'cacert = "/usr/share/elasticsearch/config/certs/ca.crt"' \
    "user = \"monitoring:$(<passwords/elasticsearch-monitoring)\"" >elasticsearch/curlrc
for node in elasticsearch-2 elasticsearch-3; do cp elasticsearch/{users,users_roles,curlrc} "$node/"; done

echo "deploy/secrets is complete. Keep a copy in a safe place; certificates end $(openssl x509 -in kafka/tls.crt -noout -enddate | cut -d= -f2)"

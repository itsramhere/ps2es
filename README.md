# Postgres to Elasticsearch sync pipeline

Keeps an Elasticsearch index in step with a Postgres product catalogue using
change data capture:

```
loadgen -> Postgres -> Debezium -> Kafka -> (indexer) -> Elasticsearch
```

**Status: phase 1 only.** Changes reach Kafka. There is no indexer yet, so
nothing is written to Elasticsearch.

## Prerequisites

- Docker with Compose v2
- Go 1.27
- `make`, `bash`, `curl`, `jq`
- About 4 GB of free memory

## Quick start

```sh
make up      # start everything; returns once the connector is streaming
make smoke   # check that changes arrive in Kafka as expected
make load    # generate traffic (30s by default)
make test    # unit tests
make down    # stop, keep data
make clean   # stop, delete data
```

Load generator options:

```sh
make load ARGS="-rate 200 -duration 1m -workers 8 -seed 42"
make load ARGS="-mix insert=10,update=70,delete=10,reinsert=10"
go run ./cmd/loadgen -h
```

To look at the events:

```sh
docker compose -f deploy/docker-compose.yml exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:19092 --topic cdc.public.products --from-beginning --max-messages 5
```

## Ports

All are bound to 127.0.0.1. There is no authentication worth the name (Postgres
is `postgres`/`postgres`), so this is for local development only.

| Service        | Port | Override with        |
|----------------|------|----------------------|
| Postgres       | 5432 | `POSTGRES_PORT`      |
| Kafka          | 9092 | `KAFKA_PORT`         |
| Kafka Connect  | 8083 | `CONNECT_PORT`       |
| Elasticsearch  | 9200 | `ELASTICSEARCH_PORT` |

For example, `make up POSTGRES_PORT=15432`. Pass the same value to later targets.

## Layout

```
cmd/loadgen/   load generator
deploy/        Compose file, connector config, topic and connector setup
migrations/    Postgres schema, applied when the database is first created
test/          end-to-end smoke test (build tag "smoke")
```

`make clean` is needed to apply a changed migration.

## Change events

Topic `cdc.public.products`, 6 partitions. The key is `{"id": N}`, so all changes
to one row share a partition and stay in order. Do not change the partition count
on a topic that holds data.

Each value is the full Debezium envelope as JSON without the embedded schema:
`op` (`c`, `u`, `d`, or `r` for snapshot rows), `before`, `after`, `source`
(including `lsn`) and timestamps. A delete has `after: null` and is not followed
by a tombstone.

| Postgres type  | In the event                   | Note |
|----------------|--------------------------------|------|
| `numeric`      | string, e.g. `"10.10"`         | `decimal.handling.mode=string`: exact, no float rounding |
| `timestamptz`  | ISO 8601 string in UTC         | microsecond precision is kept |
| `bigint`       | JSON number                    | decode as a 64-bit integer, not a float |
| `jsonb`        | string containing JSON         | parse it a second time |
| `char(3)`      | string                         | |

The table uses `REPLICA IDENTITY FULL`, so `before` holds the whole old row and
large unchanged values are never replaced by a placeholder. The cost is more WAL.

Postgres keeps at most 2 GB of WAL for the replication slot
(`max_slot_wal_keep_size`). If the connector is down long enough to exceed it,
the slot is lost; run `make clean && make up`.

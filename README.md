# Postgres to Elasticsearch sync pipeline

Keeps an Elasticsearch index in step with a Postgres product catalogue using
change data capture:

```
loadgen -> Postgres -> Debezium -> Kafka -> indexer -> Elasticsearch
```

**Status: phase 2.** Changes reach Elasticsearch, and crashes, duplicates and
replays do not corrupt it. Still to come: a reconciler that compares and repairs
the two stores, reindexing without downtime, and metrics.

## Prerequisites

- Docker with Compose v2
- Go 1.27
- `make`, `bash`, `curl`, `jq`
- About 4 GB of free memory

## Quick start

```sh
make up      # start everything; returns once the connector is streaming
make smoke   # check that changes arrive in Kafka as expected
make index   # run the indexer until Ctrl-C (use a second terminal for the rest)
make load    # generate traffic (30s by default)
make test    # unit tests
make integration   # indexer tests against the running stack, about a minute
make down    # stop, keep data
make clean   # stop, delete data
```

Search through the alias, which hides deleted products:

```sh
curl -s 'localhost:9200/products_read/_search?q=category:toys&size=3' | jq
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
cmd/indexer/         Kafka to Elasticsearch
cmd/loadgen/         load generator
internal/cdc/        change event parsing and the version rule
internal/transform/  the search document and its index mapping
internal/esbulk/     versioned bulk writes with retries
deploy/              Compose file, connector config, topic and connector setup
migrations/          Postgres schema, applied when the database is first created
test/                tests against the stack (build tags "smoke", "integration")
```

`make clean` is needed to apply a changed migration.

Do not run `make load` during `make integration`. The tests remove their own
rows, indices, topics and groups, but their product events stay in the change
topic.

## Change events

Topic `cdc.public.products`, 6 partitions. The key is `{"id": N}`, so all changes
to one row share a partition and stay in order. Do not change the partition count
on a topic that holds data.

The topic keeps every event for ever (`retention.ms=-1`). An index is rebuilt by
replaying the whole topic, so an expired event would be a missing change. The
cost is disk space that only `make clean` gives back.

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

Debezium does not send `TRUNCATE` by default, so truncating the table leaves the
old documents in the index. Use `DELETE`.

## Indexer

```sh
make index ARGS="-batch-records 500"
go run ./cmd/indexer -h
```

One process runs one loop: read a batch, write it to Elasticsearch, send what can
never be indexed to the dead-letter topic, commit the offsets. To scale, start
more processes: they share the topic's partitions, up to one process per
partition. Ctrl-C or SIGTERM abandons the current batch, which is then read again.

**Offsets.** An offset is committed only after every event up to it is indexed,
superseded by a newer version, or acknowledged by the dead-letter topic. A crash
therefore repeats events but never skips one.

**Versions.** Each document has the external version of the change that wrote it:
the Postgres log position (`source.lsn`), or 1 for a snapshot row, so any live
change beats a snapshot. Elasticsearch refuses a version that is not higher than
the one it holds. That 409 counts as success, and it is what makes repeated and
reordered events harmless. Log positions are only comparable within one Postgres
cluster: after moving to a new one, build a new index.

**Deletes.** A delete writes `{"id": N, "deleted": true}` with the delete's
version. Elasticsearch forgets the version of a really deleted document after a
minute, and a late update could then bring the row back.

**Failures.**

| What fails | What happens |
|---|---|
| Network, 429, 5xx | retried with backoff until it works; only the failed items are sent again |
| One event is malformed, or Elasticsearch cannot parse its document | dead letter; later events continue |
| Index missing or closed, wrong mapping, access refused | the process stops with an error and commits nothing for that batch |

### Index and alias

At startup the indexer creates `products_v1` if it is absent, with the strict
mapping in `internal/transform/index.json`. `price` is a string in `_source`, so it
stays exact, and a number in the index, so it sorts and filters. Dates keep their
microseconds in `_source` but sort by millisecond. `attributes` must be a JSON
object.

It adds the alias `products_read`, which filters out deleted documents, only if no
such alias exists, and never moves it. Read through the alias. Elasticsearch does
not create `products*` indices on its own (`action.auto_create_index`).

The consumer group is `indexer-<index>`, so every index has its own offsets and a
new one is filled from the start of the topic. If the index is missing but its
group has offsets, the indexer refuses to start, because it would skip the events
already consumed. To rebuild the index, stop its indexers and delete the group:

```sh
docker compose -f deploy/docker-compose.yml exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:19092 --delete --group indexer-products_v1
```

### Dead letters

Topic `cdc.public.products.dlq` holds the original key and value, with the headers
`error`, `topic`, `partition` and `offset`. A crash can write the same dead letter
twice. Until the row changes again, its document stays as it was before the failed
event. To list them:

```sh
docker compose -f deploy/docker-compose.yml exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:19092 --topic cdc.public.products.dlq --from-beginning \
  --timeout-ms 5000 --formatter-property print.headers=true --formatter-property print.key=true
```

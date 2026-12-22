# Postgres to Elasticsearch sync pipeline

Keeps an Elasticsearch index in step with a Postgres product catalogue using
change data capture:

```
loadgen -> Postgres -> Debezium -> Kafka -> indexer -> Elasticsearch
              ^                                             ^
              +----------------- reconciler ----------------+
```

**Status: phase 3.** Changes reach Elasticsearch, and crashes, duplicates and
replays do not corrupt it. A reconciler proves that the two stores match and
repairs the index where they do not. Still to come: reindexing without downtime,
and metrics.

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
make reconcile   # compare Elasticsearch with Postgres
make test    # unit tests
make integration   # indexer and reconciler tests against the running stack, about 90 seconds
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
cmd/reconciler/      compares Elasticsearch with Postgres and repairs it
internal/cdc/        change event parsing and the version rule
internal/transform/  the search document and its index mapping
internal/esbulk/     versioned bulk writes with retries
internal/pipeline/   defaults and offset lookup shared by the commands
internal/reconcile/  finding, confirming and repairing differences
deploy/              Compose file, connector config, topic and connector setup
migrations/          Postgres schema, applied when the database is first created
test/                tests against the stack (build tags "smoke", "integration")
```

`make clean` is needed to apply a changed migration.

Do not run `make load` during `make integration`. The tests remove their own
rows, indices, topics and groups, but their product events stay in the change
topic, and one of those rows cannot be indexed, so it leaves dead letters.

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
old documents in the index. Use `DELETE`, or run the reconciler with `-repair`
afterwards.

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

## Reconciler

```sh
make reconcile                  # check only
make reconcile ARGS="-repair"   # check, repair, check again
go run ./cmd/reconciler -h
```

It compares every row with its document and every live document with its row, then
exits. Without `-repair` it changes no row and no document. It can run while the
table is being written to. The indexer should be running, and a repair needs it.

The report counts each kind of difference and lists up to 10 ids of each. For a
stale document it names the fields that differ:

```
checked: rows=622 documents=622
found: missing=1 tombstoned=0 stale=1 orphan=0 foreign-id=0 version-ahead=0
  missing: 17
  stale: 42 (name price)
unsettled: 0
result: differences remain
```

| Class | Meaning | `-repair` |
|---|---|---|
| `missing` | the row has no document | touches the row |
| `tombstoned` | the row exists, but its document is marked as deleted | touches the row |
| `stale` | the document's content differs from the row | touches the row |
| `orphan` | a live document has no row | writes a tombstone |
| `foreign-id` | the pipeline cannot have written this `_id`, for example `abc` | none: delete it by hand |
| `version-ahead` | the document's version is higher than the current log position, so no change can overwrite it | none: rebuild the index |

| Exit code | Meaning |
|---|---|
| 0 | in sync, or everything was repaired |
| 1 | differences remain |
| 2 | wrong flags |
| 3 | could not determine: an error, an interruption, a stuck pipeline, or only `unsettled` rows |

`go run` and `make` replace these codes with their own. In a script, build the
command first with `go build -o reconciler ./cmd/reconciler`.

### How a difference is confirmed

A change that is still on its way looks the same as damage. Each suspect is
therefore checked again:

1. Read the row's version (`xmin`), then the current log position.
2. Wait until every change before that position has gone through Debezium, Kafka
   and the indexer.
3. Read the document, then the row.

The difference is real only if the row is still the same version and the document
is not newer than the log position. Otherwise the suspect gets another round, three
in total. A row that keeps changing is then reported as `unsettled`, never as a
difference, and is not repaired.

If the pipeline makes no progress for `-settle-timeout` (30s), because the indexer,
Debezium or the replication slot has stopped, the reconciler stops with exit code
3 and repairs nothing.

Debezium confirms its log position to Postgres every second, but only after a
change to this table. On a quiet table the reconciler instead waits until Postgres
has sent the log and no event has reached Kafka for `-grace` (2s). If Debezium
stalls for longer than that while it holds events, a change on its way can be
reported as a difference. Repairing it does no harm.

### What a repair does

The reconciler never writes product data to Elasticsearch. It touches the row with
`UPDATE products SET id = id`, which changes no column, `updated_at` included, but
makes Debezium send the row again. The indexer then writes the document. A row that
another transaction has locked is skipped.

An orphan gets a tombstone at its version plus one. A later change to that id has a
much higher version, so it still wins.

After the repair, the same confirmation runs again. What is still wrong is listed
as `unrepaired`. The usual cause is a row that cannot be indexed: look for it in the
[dead letters](#dead-letters). Each repair of such a row adds another one.

### Limits

- It reads both stores completely, so its run time grows with the table.
- `-index` must name the index, not the alias.
- A tombstone with a version that is too high is noticed only once its row exists
  again.
- `-group` must be the group that fills the index. With another one, the check
  waits for the wrong indexer.

# Postgres to Elasticsearch sync pipeline

Keeps an Elasticsearch index in step with a Postgres product catalogue using
change data capture:

```
loadgen -> Postgres -> Debezium -> Kafka -> indexer -> Elasticsearch
              ^                                             ^
              +----------------- reconciler ----------------+
              +----------------- reindexer -----------------+
```

**Status: phase 4.** Changes reach Elasticsearch, and crashes, duplicates and
replays do not corrupt it. A reconciler proves that the two stores match and
repairs the index where they do not. A reindexer replaces the index, for example
to change its mapping, while reads and writes continue. Still to come: metrics.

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
make integration   # tests of the programs against the running stack, about 2 minutes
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
cmd/reindexer/       builds another index and moves the read alias to it
internal/cdc/        change event parsing and the version rule
internal/transform/  the search document and its index mapping
internal/esbulk/     versioned bulk writes with retries
internal/esindex/    index creation and the read alias
internal/pipeline/   defaults and Kafka lookups shared by the commands
internal/products/   reading the products table
internal/reconcile/  finding, confirming and repairing differences
deploy/              Compose file, connector config, topic and connector setup
deploy/mappings/     an example of a changed index mapping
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

The topic keeps every event for ever (`retention.ms=-1`). An indexer whose group
has no offsets fills its index by replaying the whole topic, so an expired event
would be a missing change. The cost is disk space that only `make clean` gives
back. An index that [the reindexer](#reindexing) builds comes from Postgres and
needs only the events since its build began.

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
change beats a snapshot. The reindexer writes the rows it copies as version 1
too. Elasticsearch refuses a version that is not higher than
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
such alias exists, and never moves it. Only [`reindexer switch`](#reindexing)
does. Read through the alias. Elasticsearch does not create `products*` indices on
its own (`action.auto_create_index`).

The consumer group is `indexer-<index>`, so every index has its own offsets. A
group without offsets starts at the beginning of the topic. If the index is
missing but its group has offsets, the indexer refuses to start, because it would
skip the events already consumed.

To rebuild an index that searches still use, [build another one](#reindexing). To
refill a lost one by replaying the topic, stop its indexers and delete the group:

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
| `version-ahead` | the document's version is higher than the current log position, so no change can overwrite it | none: [build another index](#reindexing) |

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

## Reindexing

The mapping of an existing field cannot be changed in place. The reindexer builds
a second index beside the first, and then moves the alias. Searches and writes go
on all the time.

```sh
make reindex ARGS="build -index products_v2"    # create the index and copy every row into it
make reindex ARGS="switch -index products_v2"   # check the index, then point the alias to it
go run ./cmd/reindexer build -h
```

### Change the mapping

This changes how Elasticsearch indexes the documents, not the documents
themselves. The example, `deploy/mappings/name-prefix.json`, adds the sub-field
`name.prefix`, which finds a product by the first letters of a word in its name.
The indexer of `products_v1` runs in a terminal of its own (`make index`), and
keeps running until the last step.

1. Write the new index body to a file. Start from a copy of
   `internal/transform/index.json` and keep every field, `deleted` included.

2. Build the new index:

   ```sh
   make reindex ARGS="build -index products_v2 -mapping deploy/mappings/name-prefix.json"
   ```

   If the build stops for any reason, run the same command again.

3. Start an indexer for the new index in another terminal, and leave it running.
   Do not start it before the build has created the index: the indexer would
   create it with the built-in mapping.

   ```sh
   make index ARGS="-index products_v2"
   ```

4. Move the alias once that indexer has printed `indexing ... as group
   indexer-products_v2`:

   ```sh
   make reindex ARGS="switch -index products_v2"
   ```

5. Use the new mapping through the alias:

   ```sh
   curl -s 'localhost:9200/products_read/_search?q=name.prefix:lam&size=3' | jq '.hits.hits[]._source.name'
   ```

6. If something is wrong, go back. `products_v1` is up to date, because its
   indexer never stopped. The same checks run on it.

   ```sh
   make reindex ARGS="switch -index products_v1"
   ```

   Run step 4 again to return to the new index.

7. Retire the old index when you no longer need a way back. Nothing does this for
   you. Stop the indexer of `products_v1` with Ctrl-C, and check that the alias
   points only to `products_v2`:

   ```sh
   curl -s localhost:9200/_alias/products_read | jq keys
   ```

   Then delete the index, and after it the group:

   ```sh
   curl -s -X DELETE localhost:9200/products_v1
   docker compose -f deploy/docker-compose.yml exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
     --bootstrap-server localhost:19092 --delete --group indexer-products_v1
   ```

`make index` and `make reconcile` still default to `products_v1`. From now on pass
`-index products_v2`, or change `Index` in `internal/pipeline/pipeline.go`. Also
copy the new mapping to `internal/transform/index.json`, which every later index
is created from. This does not affect indices that exist.

### Change the document

A change to `transform.Document`, such as a new field, needs two versions of the
programs. The old one keeps feeding the old index while the new one fills the new
index. The steps are the same except for these:

- Before you change the code, build the old programs:

  ```sh
  go build -o ../old/ ./cmd/indexer ./cmd/reindexer ./cmd/reconciler
  ```

  Restart the indexer of `products_v1` as `../old/indexer`. Never run the new
  version on that index. It would stop at the strict mapping, or fill the index
  with documents of the new form.
- Change `internal/transform/index.json` together with `transform.Document`, and
  build without `-mapping`.
- Go back with `../old/reindexer switch -index products_v1`. The check compares an
  index with the documents that its own version builds, so the new version finds
  every old document stale and refuses.

### What the switch checks

`switch` refuses if

- the index does not exist,
- no indexer is running in the index's consumer group, or
- a check by the [reconciler](#reconciler) finds a difference or cannot decide.

Rows that the check reports as `unsettled` do not count. They changed during the
check, so another event will write their whole document.

A row that cannot be indexed is `missing` in every index and blocks the switch.
Correct the row in Postgres, or use `-force`. To repair other differences, run
`make reconcile ARGS="-index products_v2 -repair"`.

`-force` skips the last two checks and needs only Elasticsearch, so it also works
while Postgres or Kafka is down. Searches may then miss products until the
index's indexer has caught up.

| Exit code | Meaning |
|---|---|
| 0 | done, or the alias already pointed there |
| 1 | refused or failed; the message says which |
| 2 | wrong flags |
| 3 | the index is built, but some rows cannot be indexed; the output counts them and lists up to 10 |

As with the reconciler, `go run` and `make` replace these codes with their own.

### Why no change is lost

`build` works in this order:

1. Read the end of the change topic.
2. Create the index.
3. Commit that end as the start of the group `indexer-<index>`.
4. Read the rows from Postgres page by page and write them as version 1.

A change before the noted end was committed before the rows are read, so the rows
contain it. The new indexer reads every later change. Many changes are covered
twice, and there the version decides: an event is always newer than a copied row,
whichever arrives first, so a copy never undoes an update or a delete. A
transaction that is still open while its row is read also wins later. It would
not if the copy carried the current log position.

A build that stopped starts again from the first row. It keeps the offsets of the
group: moving them forward would skip the changes to rows that the first attempt
had copied. If the index holds documents but its group has no offsets, for example
because Kafka expired them after a week without an indexer, `build` refuses. Delete
the index and build again.

The alias moves in one request, which removes it from every other index and adds
it to the new one. Elasticsearch applies both at once.

### Limits

- `build` copies the whole table, and `switch` compares the whole table.
- Both indices exist at the same time, so they need disk space for both, and two
  indexers read every change.
- `-dsn` must name the primary. A replica that lags behind could miss changes that
  the topic already holds.
- `build` keeps an index that already exists as it is, and ignores `-mapping`
  then. To correct a mapping, delete the new index and build again.
- While the alias points to the new index, an index that nobody feeds is not a way
  back. Keep the old indexer running.

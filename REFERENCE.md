# Reference

How to use each part of the pipeline. [README.md](README.md) explains what it is,
[DESIGN.md](DESIGN.md) how it is built, and [BENCHMARKS.md](BENCHMARKS.md) how it behaves
under faults and load.

## Load generator

```sh
make load ARGS="-rate 200 -duration 1m -workers 8 -seed 42"
make load ARGS="-mix insert=10,update=70,delete=10,reinsert=10"
make load ARGS="-mix insert=40,update=40,delete=9,reinsert=10,details=1"
go run ./cmd/loadgen -h
```

It creates the categories and brands that it uses, if they do not exist. `details` changes
their names and descriptions. It is off by default, because each such change also updates
every product concerned, once [`fanout`](#fanout) runs.

It updates and deletes rows that are already in the table, not only its own. Descriptions
are made of random words, and nearly all of them differ, which is hard work for
Elasticsearch. `-vocabulary 10000` takes the words from a fixed list of that length.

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
| Grafana        | 3000 | `GRAFANA_PORT`       |
| Prometheus     | 9090 | `PROMETHEUS_PORT`    |
| Kafka and Postgres exporters | 9308, 9187 | fixed, `prometheus.yml` names them |
| Indexers' metrics | 9101 to 9104 | the indexer's `-metrics`, and `prometheus.yml` |

For example, `make up POSTGRES_PORT=15432`. Pass the same value to later targets.

## Layout

```
cmd/indexer/         Kafka to Elasticsearch
cmd/fanout/          passes changes of categories and brands on to their products
cmd/loadgen/         load generator
cmd/reconciler/      compares Elasticsearch with Postgres and repairs it
cmd/reindexer/       builds another index and moves the read alias to it
internal/cdc/        change event parsing and the version rule
internal/transform/  the search document and its index mapping
internal/esbulk/     versioned bulk writes with retries
internal/esindex/    index creation and the read alias
internal/pipeline/   what the commands share: defaults, reading from Kafka, retries of Postgres
internal/products/   reading and touching products, with their categories and brands
internal/bench/      arithmetic of the benchmarks
internal/reconcile/  finding, confirming and repairing differences
deploy/              Compose file, connector config, topic and connector setup
deploy/mappings/     an example of a changed index mapping
deploy/monitoring/   Prometheus configuration and alerts, Grafana dashboard
migrations/          Postgres schema, applied when the database is first created
test/                tests against the stack (build tags "smoke", "integration", "faults")
                     and the benchmarks ("bench")
benchmarks/          raw results behind the tables in BENCHMARKS.md
assets/              the demo in README.md
```

`make clean` is needed to apply a change to `001_products.sql`. `make up` applies the
other two every time.

## Tables

`products.category` and `products.brand` hold codes, and refer to the tables `categories`
and `brands`:

| Column | Note |
|---|---|
| `code` | the primary key, any text |
| `name` | required |
| `description` | empty by default |
| `updated_at` | not set by itself: whoever changes the row sets it |

A category must exist before a product can have it, and cannot be deleted while a product
has it.

### Upgrading

A database from before these tables existed gets them from `make up`, which fills them with
the values in use. The name is then the code. Existing indices have no place for the new
fields, so build another one:

1. Leave the old indexer running. If you no longer have it, build it
   from an older checkout.
2. Run `make up`. Creating the foreign keys stops writes to `products` until every row is
   checked. If another transaction keeps the table busy for 5 seconds, `make up` fails
   with `lock timeout` and has changed nothing in the tables. Run it again.
3. Make sure that whatever writes products creates new categories and brands first.
4. Run `make fanout` in a terminal of its own.
5. Follow [change the document](#change-the-document) from the build on.

This was tried by hand on a table of 12,000 products under load. All 2,354 searches
during it succeeded.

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
the slot is lost. Read [what to do then](#a-lost-replication-slot).

That limit counts everything written to Postgres, not only the changes to
`products`, and Debezium confirms its position only when it receives something.
Every 5 seconds it therefore updates the one row of `debezium_heartbeat`. Without
this, writes to other tables would use up the 2 GB while `products` is quiet, and
the slot would be lost although Debezium runs. The heartbeats go to the topic
`__debezium-heartbeat.cdc`, which nothing reads, and never to the change topic. Any
other database that this pipeline is pointed at needs the table and its place in
the publication too.

Debezium asks Postgres for changes every 50 ms (`poll.interval.ms`). Its default of 500 ms
uses a little less CPU time and adds about half a second to the delay.

Changes of the two other tables go to `cdc.public.categories` and `cdc.public.brands`, with
the key `{"code": "..."}` and the same settings. These tables have the usual replica
identity, so `before` is absent unless the code itself changes.

Debezium ignores messages that an application writes with `pg_logical_emit_message`
(`message.prefix.exclude.list`). Otherwise it would send them to a topic that does not
exist here, and stop at the first one.

Debezium does not send `TRUNCATE` by default, so truncating the table leaves the
old documents in the index. Use `DELETE`, or run the reconciler with `-repair`
afterwards.

### A lost replication slot

When a slot is lost, Postgres has dropped changes that Debezium had not read. They never
reach Kafka, and Debezium does not start again by itself. The same is true if somebody has
dropped the slot. `make up` then stops with an error, because going on would hide that
changes are missing. To repair the index:

```sh
make up        # start what is down; ends with the error
make index     # in another terminal, if no indexer is running; the same for make fanout
make recover   # make a new slot, then compare every row with its document and repair
```

`make recover` deletes no data. Searches and writes can go on, and searches become correct
step by step. It does this:

1. Only if the slot is lost or missing: stop the connector, drop the slot, delete the
   connector's offsets, and start it with `snapshot.mode=no_data`. Debezium makes a new slot
   and reads on from there.
2. The same as `make up` does for the connector, which also puts `connector.json` back.
3. [`make reconcile ARGS="-repair"`](#reconciler). `make recover` passes its own `ARGS` on.

If it fails or is interrupted, run it again. It continues from the state it finds. After
step 2 `make up` succeeds again, although the index is not repaired yet. If step 3 ends with
`unsettled` rows, they changed too often to judge, which is normal under load. Run it again,
or check later with `make reconcile`.

- **Other indices** need the repair too. Run `make reconcile ARGS="-repair -index X"` for
  each.
- **The change topic** stays without the changes that were lost. An index that is filled
  later [by replaying it](#index-and-alias) needs a repair.
- **Open transactions.** Postgres makes a new slot only when all transactions that were
  writing at that moment have ended. If that takes over 2 minutes, `make recover` fails. End
  them and run it again.

## Indexer

```sh
make index ARGS="-batch-records 500"
go run ./cmd/indexer -h
```

One process runs one loop: read a batch, write it to Elasticsearch, send what can
never be indexed to the dead-letter topic, commit the offsets. To scale, start
more processes: they share the topic's partitions, up to one process per
partition. Ctrl-C or SIGTERM abandons the current batch, which is then read again.

**Category and brand.** The fields `category` and `brand` hold the codes.
`category_details` and `brand_details` each hold a `name` and a `description`, which the
indexer reads from Postgres, in one query for each batch. The name can be searched as
text, and as a whole with `category_details.name.keyword`. If the row is gone, which can
only be when an old event is read again, the field is absent. `-dsn` must name the
primary. The indexer refuses a replica, which could give an older name.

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
| Kafka is away | the indexer waits and goes on when it is back; it gives up only while it starts. It also stops if it cannot commit for a minute because the change topic is gone, or if that topic was created anew |
| Postgres is away, stops, is overloaded, or a statement takes a minute | the indexer tries again every second; it gives up only while it starts, after 30 seconds. Other errors of Postgres stop it |
| One event is malformed, or Elasticsearch cannot parse its document | dead letter; later events continue |
| Index without fields that the documents have | the indexer refuses to start and names them: [build another index](#reindexing) |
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

If a [replication slot was ever lost](#a-lost-replication-slot), the topic lacks some
changes, and the index then shows rows that were deleted. Run
`make reconcile ARGS="-repair"` once the indexer has caught up. An index that the reindexer
builds does not have this problem.

### Dead letters

Topic `cdc.public.products.dlq` takes those of the indexer and of `fanout`. It holds the original key and value, with the headers
`error`, `topic`, `partition` and `offset`. A crash can write the same dead letter
twice. Until the row changes again, its document stays as it was before the failed
event. To list them:

```sh
docker compose -f deploy/docker-compose.yml exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:19092 --topic cdc.public.products.dlq --from-beginning \
  --timeout-ms 5000 --formatter-property print.headers=true --formatter-property print.key=true
```

## fanout

```sh
make fanout
make fanout ARGS="-rate 1000"
go run ./cmd/fanout -h
```

It waits for changes of categories and brands, and touches every product that refers to
the changed one with `UPDATE products SET id = id`. Debezium sends each of these products
again, and the indexers write the documents with the new name. One `fanout` serves all
indices. Leave it running: without it, documents keep old names. Kafka also forgets its
offsets after a week without it, and it then passes on every change ever made, which does
no harm but takes long.

| Flag | Default | Meaning |
|---|---|---|
| `-rate` | 500 | most products a second, 0 for no limit |
| `-batch-rows` | 100 | most products in one transaction, and so locked at once |
| `-slot` | `debezium_products` | the replication slot to watch |
| `-dsn`, `-brokers` | the local stack | also `$DATABASE_URL` and `$KAFKA_BROKERS` |

- **Offsets** are committed after every change that was passed on. A crash repeats the last
  one. Several waiting changes of one category count as one.
- **A locked product** does not hold up the others of its category, but `fanout` then waits
  for it before it takes the next change.
- **The slot.** It pauses, and says so, while Debezium is so far behind that over half of
  the 2 GB of log is in use, or if the slot does not exist. One touch of a product with a
  description of 4 KB adds about 5 KB of log.
- **More than one** share the partitions of the two topics, each with its own `-rate`.

With `-rate 0`, Elasticsearch or Debezium can fall far behind, and searches then show other
changes late too.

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

1. Read the versions (`xmin`) of the row, its category and its brand, then the current
   log position.
2. Wait until every change before that position has gone through Debezium and Kafka, until
   `fanout` has passed on the changes of categories and brands among them, and until the
   touches it made have gone through Debezium, Kafka and the indexer.
3. Read the document, then the row.

The difference is real only if all three are still the same version and the document
is not newer than the log position. Otherwise the suspect gets another round, three
in total. A row that keeps changing is then reported as `unsettled`, never as a
difference, and is not repaired.

If the pipeline makes no progress for `-settle-timeout` (30s), because the indexer,
`fanout`, Debezium or the replication slot has stopped, the reconciler stops with exit code
3 and repairs nothing. `fanout` need not run if no change waits for it. It shows progress
only when it is done with a category or brand, so for one with more than 15,000 products
pass a longer time, such as `-settle-timeout 5m`.

Debezium confirms its log position to Postgres every second while this table
changes, and otherwise after a [heartbeat](#change-events), every 5 seconds. On a
quiet table the reconciler does not wait for that. It is enough that Postgres has
sent the log and no change event has reached Kafka for `-grace` (2s). If Debezium
stalls for longer than that while it holds events, a change on its way can be
reported as a difference. Repairing it does no harm.

### What a repair does

The reconciler never writes product data to Elasticsearch. It touches the row with
`UPDATE products SET id = id`, which changes no column, `updated_at` included, but
makes Debezium send the row again. The indexer then writes the document. A row that
another transaction has locked is skipped.

Before each 100 rows it waits while over half of the 2 GB of log that Postgres may keep for
the replication slot is in use, as [`fanout`](#fanout) does. If none of that log becomes
free for `-settle-timeout`, because Debezium is stuck or a transaction stays open, it stops
with exit code 3. The rows touched so far are repaired. Run it again for the rest.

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

- While names change all the time, it waits for `fanout` in every round. A check of 6,600
  products took 2 minutes with ten changes of names a second.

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

If changes of categories or brands wait, [`fanout`](#fanout) must be running. For a very
large category, `switch` takes `-settle-timeout` like the reconciler.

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

The same holds for a category that is renamed during the copy: `fanout` touches its products
after the noted end, and these events are newer than the copied rows.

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

## Monitoring

```sh
make monitoring   # also applies changed rules
make test-alerts  # unit tests of the alert rules, needs no stack
```

- The dashboard is at <http://localhost:3000>. It needs no login.
- The alerts are at <http://localhost:9090/alerts>, with what to do for each. The
  dashboard lists those that are on. Nothing sends them anywhere.

`make down` stops the monitoring with the rest and keeps its history. `make clean`
deletes it.

Prometheus runs in a container and the indexers do not. On Linux it uses the host's
network to reach them, and elsewhere the name `host.docker.internal` that Docker
Desktop provides. The Makefile chooses by `uname`. With Docker Desktop inside WSL, use
`make monitoring HOST_NETWORK=`, and the same for `down` and `clean`.

### The indexer's metrics

Each indexer serves its metrics on the first free port from 9101 to 9104, so that
several can run side by side. Prometheus asks all four, and an unused one shows as
down there, which is normal. If all are taken, the indexer says so and works
without metrics. `-metrics host:port` or `-metrics host:first-last` chooses other
ports, and `-metrics ""` turns them off.

| Metric | Meaning |
|---|---|
| `indexer_events_total` | events by `outcome`: `indexed`, `superseded` or `dead_lettered` |
| `indexer_elasticsearch_retries_total` | requests to Elasticsearch that were sent again |
| `indexer_batch_duration_seconds` | from receiving a batch to committing its offsets |
| `indexer_commit_to_indexed_seconds` | from the commit in Postgres until Elasticsearch had stored the change |
| `indexer_commit_to_searchable_seconds` | from the commit in Postgres until a search found the change |
| `indexer_searchable_pending_seconds` | how long the change being measured has waited so far, 0 if there is none |

The two delays differ. Elasticsearch shows new documents to searches only after a
refresh, once a second by default.

- **Commit to indexed** covers every live change that was indexed. Snapshot rows and
  superseded events have no meaningful delay and are left out.
- **Commit to searchable** is a sample. At most once a second the indexer picks one
  change of the batch it has just written and searches for it every 100 ms until it
  shows up. A slow or failing search costs samples and never delays indexing. These
  searches keep Elasticsearch refreshing every second. Without any search for 30
  seconds, it would stop until the next one.

Both delays compare the clock of Postgres with that of the indexer's host.

`fanout` has no metrics of its own. The dashboard shows how many changes of categories and
brands wait for it.

### Alerts

| Alert | Meaning | What to do |
|---|---|---|
| `DebeziumNotReading` | Nothing has read the replication slot for a minute, or it does not exist. Changes wait in Postgres. | Read the log of `connect`, then `make up`, which restarts a failed connector. |
| `ReplicationSlotFillingUp` | The slot keeps more than half of the 2 GB it may keep. | The same, and check that Kafka runs. If both do, look for a very long transaction in Postgres. |
| `ReplicationSlotLost` | Postgres dropped log that Debezium had not read. Changes are missing. | `make up`, then `make recover`. This deletes no data. Read [a lost replication slot](#a-lost-replication-slot). |
| `IndexerNotCatchingUp` | An indexer runs, but over 1000 events wait and they do not get fewer, or some wait and none is finished. | Read the indexer's output. If Elasticsearch is unavailable, bring it back. Otherwise start another indexer. |
| `NoIndexerRunning` | Events have waited for 2 minutes and no indexer is in the group, or none has ever run. | `make index`, for that index. If one runs, read its output: Kafka drops an indexer that is stuck in one batch, for example while Elasticsearch is away, once another one joins or leaves. It returns by itself. For a retired index, [delete its group](#reindexing). While the reindexer builds an index, wait. |
| `DetailsNotPassedOn` | A change of a category or brand has waited for over 10 minutes. Searches show its old name. | `make fanout`. If it runs, read its output: it can be busy with a very large category, wait for a locked product, or have paused because the replication slot is filling up. |
| `NewDeadLetter` | An event of the last 15 minutes could not be processed. | Look at the [dead letters](#dead-letters) and correct the row. |
| `SearchableDelayHigh` | For 3 minutes, one change in ten has taken more than 10 seconds to become searchable, or one has waited over a minute. | After an outage, wait for the lag to drain. Otherwise compare the two delays: if only this one is high, Elasticsearch is slow to refresh or search. |
| `MonitoringSourceDown` | Prometheus gets no data from Kafka or Postgres, so other alerts cannot fire. | Check that the service itself runs, then `make monitoring`. |

## Tests

```sh
make test          # unit tests, need no stack
make test-alerts   # unit tests of the alert rules, need no stack
make smoke         # changes arrive in Kafka as expected
make integration   # the programs against the running stack, 10 minutes or more
make faults        # kills each part of the stack, about 40 minutes
```

`.github/workflows/ci.yml` runs the first four on every push, with the race detector and
checks of formatting and `go.mod`.

Do not run `make load` or `make fanout` during `make integration`. The tests remove their own
rows, indices, topics and groups, but their product events stay in the change
topic, and one of those rows cannot be indexed, so it leaves dead letters. Several
tests read the whole topic, so they get slower with every run. After the fault tests
or a long load, start with `make clean && make up`.

## Fault tests

```sh
make faults                                     # about 40 minutes
make faults ARGS="-run TestKafkaRestart"        # one of them
make faults ARGS="-run TestElasticsearchOutage -args -outage 5m"
```

**These tests stop and kill the containers of this stack.** Do not use the stack
for anything else meanwhile, and stop your own indexers and `fanout` first. Each test starts what
it took down, even if it fails, and `make faults` ends with `make up`. If you
interrupt it, run `make up` yourself, and `make recover` if that asks for it.

The tests of a lost slot write 2.2 GB of log to Postgres. An index of your own misses the
changes of their rows afterwards. Run `make reconcile ARGS="-repair"` for it.

Every test changes rows all the time, also during the fault, and renames a category or
brand every second, which a `fanout` passes on. It ends by comparing
every row with its document, and then the reconciler must report exit code 0.

| Fault | What must happen |
|---|---|
| Indexers are killed and replaced, 10 times | Nothing is lost from the batches they held. |
| Indexers join and leave, between 1 and 4 | The partitions move, and nothing is lost. |
| Elasticsearch is stopped, or killed, for 30 seconds. The second time an indexer is killed meanwhile | The lag grows and no offset is committed. Afterwards the lag drains. |
| Debezium is stopped, or killed, until `DebeziumNotReading` fires, more than a minute | The slot is inactive and keeps more log, and Debezium then catches up. |
| Kafka is stopped, or killed, for 30 seconds, also in the middle of a batch | The indexer waits, commits what it had finished and goes on by itself. |
| Postgres is stopped, or killed | Debezium connects again, for heartbeats too. |
| Postgres is stopped, or killed, while `fanout` is in the middle of a category | `fanout` and the indexer wait and go on by themselves. |
| `fanout` is killed and replaced, 5 times | No product is left out. |
| Debezium is stopped until its slot is lost, or its slot is dropped | `make up` refuses. The index is wrong until `make recover`, which repairs it while rows keep changing. |
| `make recover` is killed at 5 points, one after another | `make up` refuses until there is a new slot and the settings are back. The next `make recover` finishes the work. |
| `make recover` runs although nothing is wrong | Debezium keeps its connection to the slot, and no document is written. |
| A malformed event | It becomes a dead letter, the metrics and `NewDeadLetter` show it, and other events go on. |

`-outage` sets the shortest length for Elasticsearch, Debezium and Kafka. From 4 minutes
on, the Elasticsearch test also waits until `IndexerNotCatchingUp` or `NoIndexerRunning`
fires.

## Benchmarks

```sh
make clean && make up             # the results in BENCHMARKS.md began with an empty table
make bench                        # everything, about an hour
make bench ARGS="-args -quick"    # shows that it works, about 3 minutes
make bench ARGS="-run TestThroughput"
make bench ARGS="-run TestDelay -args -rates 100,300 -repeats 5"
make bench ARGS="-run 'TestThroughput/round_[0-3]/(baseline|text):'"
```

Round 0 is a warm-up, and no table contains it.

Stop your own indexers and everything else that uses the machine first. The benchmark
prints its tables and writes each run to `bench-results.jsonl`, one JSON object a line,
with the CPU use of each container. `-out` names another file, relative to `test/`.
A run whose index is wrong fails and gives no result. `make bench` then fails too.

It removes its indices, consumer groups, topics and new products. Two things stay: like
`make load`, it updates and deletes products that were in the table before, and its events
stay in the change topic, 4.7 GB after a full run. If you interrupt it, nothing is
removed. In both cases `make clean && make up` gives a fresh stack.

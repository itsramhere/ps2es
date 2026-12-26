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

All are bound to 127.0.0.1. Without [`SECURE=1`](#secure-stack) there is no authentication worth the
name (Postgres is `postgres`/`postgres`), so the plain stack is for local development only.

| Service        | Port | Override with        |
|----------------|------|----------------------|
| Postgres       | 5432 | `POSTGRES_PORT`      |
| Kafka          | 9092 | `KAFKA_PORT`         |
| Kafka Connect  | 8083, none with `SECURE=1` | `CONNECT_PORT` |
| Elasticsearch  | 9200 | `ELASTICSEARCH_PORT` |
| Grafana        | 3000 | `GRAFANA_PORT`       |
| Prometheus     | 9090 | `PROMETHEUS_PORT`    |
| Kafka and Postgres exporters | 9308, 9187 | fixed, `prometheus.yml` names them |
| Indexers' metrics | 9101 to 9104, none in containers | the indexer's `-metrics`, and `prometheus.yml` |

The [cluster](#cluster) also uses 9093 and 9094 for Kafka (`KAFKA_PORT_2`, `KAFKA_PORT_3`), and
9201 and 9202 for Elasticsearch (`ELASTICSEARCH_PORT_2`, `ELASTICSEARCH_PORT_3`). Its containers
use the network 172.30.98.0/24. If yours does too, choose the first three numbers of another
one, as in `export CLUSTER_SUBNET=10.99.98`. Every later command needs the same value.

For example, `make up POSTGRES_PORT=15432`. Pass the same value to later targets.

## Layout

```
cmd/indexer/         Kafka to Elasticsearch
cmd/fanout/          passes changes of categories and brands on to their products
cmd/loadgen/         load generator
cmd/reconciler/      compares Elasticsearch with Postgres and repairs it
cmd/reindexer/       builds another index and moves the read alias to it
cmd/backup/          daily backups of Postgres
internal/cdc/        change event parsing and the version rule
internal/transform/  the search document and its index mapping
internal/esbulk/     versioned bulk writes with retries
internal/esindex/    index creation and the read alias
internal/pipeline/   what the commands share: defaults, reading from Kafka, retries of Postgres
internal/products/   reading and touching products, with their categories and brands
internal/bench/      arithmetic of the benchmarks
internal/reconcile/  finding, confirming and repairing differences
deploy/              Compose files, connector config, topic and connector setup
deploy/postgres/     settings, accounts, archiving and restoring of Postgres
deploy/kafka/        what each account may do in Kafka
deploy/secrets/      certificates and passwords of the secure stack, not in Git
deploy/mappings/     an example of a changed index mapping
deploy/monitoring/   Prometheus configuration and alerts, Grafana dashboard
migrations/          Postgres schema, applied when the database is first created
test/                tests against the stack (build tags "smoke", "integration", "faults",
                     "cluster", "apps", "restore", "upgrade") and the benchmarks ("bench")
benchmarks/          raw results behind the tables in BENCHMARKS.md
assets/              the GIFs in README.md
Dockerfile           the images of the programs and of the backup
```

`make clean` is needed to apply a change to `001_products.sql`. `make up` applies the
other two every time.

## Cluster

```sh
make down                  # stop the small stack, if it runs; it keeps its data
make up CLUSTER=1
make index CLUSTER=1       # every target needs CLUSTER=1, or: export CLUSTER=1
make down CLUSTER=1
```

This starts three Kafka and three Elasticsearch nodes instead of one of each, from
`deploy/docker-compose.yml` and `deploy/cluster.yml`. It is a stack of its own: data does not
move between it and the small one. `make faults` and `make bench` are only for the small stack.

All nodes run on this computer. The cluster shows how the pipeline behaves when a node is
lost, and does not protect from losing the computer.

- **Memory.** Measured on a computer with 16 GB and 4 cores: about 5 GB after the start, and 7 to
  8 GB under load with the monitoring, an indexer and `fanout`. `make integration` took up to
  10 GB.
- **Disk.** Every change is stored three times in Kafka and twice in Elasticsearch.
- **The first minutes** after a start are slower than the rest, because seven Java programs
  warm up at the same time. The first start takes three to four minutes, and longer on a busy
  computer.
- **Commands with `docker compose -f deploy/docker-compose.yml`** in this document are for the
  small stack. For the cluster, write `docker compose -p elastic-sync-cluster` instead.

`-brokers` and `-elasticsearch` of all programs, and `$KAFKA_BROKERS` and `$ELASTICSEARCH_URL`,
take a list separated by commas. With `CLUSTER=1`, `make` passes all nodes. A program uses
one Elasticsearch node at a time, and goes to the next one if that fails. An application that
searches needs the same: give its client all nodes.

### What it survives

| What goes away | What happens |
|---|---|
| One Kafka node and one Elasticsearch node, whichever they are | Everything goes on after a pause. No committed change is lost. |
| The same, with their disks | The same. [Replace them](#replace-a-node) before another one goes. |
| Two Kafka nodes, or two Elasticsearch nodes | Nothing new reaches the index, and nothing is confirmed that could be lost. Changes wait in Postgres or in Kafka. With two Elasticsearch nodes gone, searches fail, or show an old state. |
| Postgres or Debezium, of which there is only one | Changes wait until it is back. Searches go on. |
| The computer | Everything stops. |

How long changes pause depends on how the nodes go away. These are the times until a change
made just after the fault was found by a search, and the longest time without a successful
search, in the [fault tests](#fault-tests-of-the-cluster) on that computer:

| Both nodes of a machine | Changes pause for | Searches fail for at most |
|---|---|---|
| are stopped | 1 to 6 s | 1.1 s |
| are killed | 8 to 31 s | 1.3 s |
| are frozen or unplugged, and the Elasticsearch node is not the master | 14 to 36 s | 33 s, mostly 12 s or less |
| the same, and it is the master | 10 to 98 s | the same |
| are cut off from the others, but still reached by the programs | 100 to 112 s | 6 s |

Such searches ask the next node after an error, or after 3 seconds without an answer.

- **Nobody announces a frozen or unplugged node.** The others wait for up to 30 seconds before
  they give it up. If it was the Elasticsearch master, the others need about as long again,
  twice, to agree on the next one.
- **Searches after a freeze.** Until the others give the frozen node up, they may still hand it
  searches, if it has a copy of the index. Each of them does so once and then prefers the other
  copy. But a node that has never had an answer from the frozen one tries it first every time.
  This happens when all searches went to the frozen node before, and lasts about 30 seconds.
- **A program that starts** while the first node of its list is frozen needs 14 seconds more,
  because it asks that one first.
- **A node that is cut off from the others only** still answers its clients. The indexer waits
  for the answer to its write, for 90 seconds as with any other, before it asks another node.
- **After two Kafka nodes were killed**, one of them is not always enough to go on. A killed node
  cannot say whether it has every change. Kafka then waits for the one that surely does, which
  is the last one that was killed. Start them all.
- **A new index** gets a second copy before the program that creates it writes to it. If there
  is no place for one, that program says so after 30 seconds and goes on.
- **After a loss, wait for green.** While Elasticsearch has only one copy of the index, losing the
  disk with that copy means [building the index again](#reindexing).

### Replace a node

A node that only stopped needs `make up CLUSTER=1`, and catches up by itself. To replace a node
whose disk is lost or damaged, here the second Kafka node:

1. Make sure that the other two are in order. Neither `KafkaCopiesMissing` nor
   `ElasticsearchNodeMissing` may name more than the node that you replace. This lists the
   partitions with too few copies, each with the nodes that have one (`Isr`). The other two
   must be in all of them. `curl -s localhost:9200/_cluster/health | jq` must say `green`,
   which takes a few minutes after a loss. While it says `red`, never delete an Elasticsearch
   volume, because it may have the only current copy.

   ```sh
   docker compose -p elastic-sync-cluster exec kafka /opt/kafka/bin/kafka-topics.sh \
     --bootstrap-server localhost:19092 --describe --under-replicated-partitions
   ```

2. Delete the container and its volume, and start a new one. The volumes are
   `elastic-sync-cluster_kafka-data`, `..._kafka-2-data`, `..._elasticsearch-data` and so on:

   ```sh
   docker compose -p elastic-sync-cluster rm --stop --force --volumes kafka-2
   docker volume rm elastic-sync-cluster_kafka-2-data
   make up CLUSTER=1
   ```

3. Wait until the command of step 1 prints nothing. For an Elasticsearch node, wait until
   `curl -s localhost:9200/_cluster/health | jq` shows three nodes and `green`.

**Never replace two at once.** A Kafka node with an empty disk votes about the state of the
cluster without remembering how it voted before. Two such nodes could agree to forget
settled facts, and the third would follow them.

## Secure stack

```sh
make down                          # stop the plain stack, if it runs; it keeps its data
echo SECURE=1 >>deploy/.env        # every target needs SECURE=1; this file sets it for all
make up                            # or, without the file: make up SECURE=1
```

`SECURE=1` works alone or with `CLUSTER=1`. It needs Docker Engine 26 or newer, and is a stack of
its own: data does not move between it and the plain one. `make` and Compose read `deploy/.env`,
which Git ignores. It is the place for everything that must last, one `NAME=value` per line.

- All connections are encrypted, and the programs check whom they talk to.
- Postgres and Elasticsearch ask for a password, Kafka for a certificate. The programs do not
  start with a wrong one.
- Kafka Connect has no login of its own, so it can only be reached from inside its container.
- Every program has [an account of its own](#accounts) with the rights that it needs.
- The indexers and `fanout` [run in containers](#programs-in-containers).
- All ports stay bound to 127.0.0.1.
- Grafana and Prometheus have no login, and the exporters none either.

### Accounts

| Account | Postgres | Kafka | Elasticsearch |
|---|---|---|---|
| `connect` | replication, read the 3 tables, write the heartbeat table | write its topics | |
| `indexer` | read the 3 tables | read the products, write dead letters | create, read and write `products*`, alias |
| `fanout` | read the 3 tables, touch products | read categories and brands, write dead letters | |
| `reconciler` | as `fanout`, and see the replication | see positions | read and write `products*` |
| `reindexer` | as `reconciler` | read the products, set positions of `indexer-*` | as `indexer` |
| `backup` | replication | | |
| `monitoring` | statistics | see positions | health of the cluster |
| `search` | | | read through `products_read` only |
| `postgres`, `admin` | everything | everything | everything |

The rights are in `deploy/postgres/accounts.sql`, `deploy/kafka/rules.txt` and
`deploy/elasticsearch-roles.yml`. `make up` applies them. An application that searches uses `search`:

```sh
curl -s --cacert deploy/secrets/ca.crt -u "search:$(cat deploy/secrets/passwords/elasticsearch-search)" \
  'https://localhost:9200/products_read/_search?size=3' | jq
```

An application that changes products needs an account in Postgres, which you add yourself. It must
not be one of those above.

The commands in this document for the plain stack become:

- `docker compose -p elastic-sync-secure`, or `elastic-sync-cluster-secure` with `CLUSTER=1`,
  instead of `docker compose -f deploy/docker-compose.yml`
- the tools in the Kafka container also need `--command-config /etc/kafka/client.properties`
- `curl` needs `https`, `--cacert` and `-u admin:...` as above

The programs also run outside containers, with these variables besides `$DATABASE_URL`,
`$KAFKA_BROKERS` and `$ELASTICSEARCH_URL`:

| Variable | Holds |
|---|---|
| `KAFKA_CA_FILE`, `KAFKA_CERT_FILE`, `KAFKA_KEY_FILE` | the authority to trust, and the program's own certificate and key; all or none |
| `ELASTICSEARCH_CA_FILE` | the authority to trust |
| `ELASTICSEARCH_USER`, `ELASTICSEARCH_PASSWORD_FILE` | the login; a login in the URL is refused, because URLs appear in logs |
| `PGPASSFILE` | the usual password file of Postgres; `sslmode` and `sslrootcert` go in the URL |

### Certificates and passwords

`make up` creates two private certificate authorities, all certificates and random passwords in
`deploy/secrets`, and never replaces one that exists. **Keep a copy of this directory in a safe
place.** Whoever has it can do everything. No backup contains it.

The certificates end after 397 days. The alert `CertificateEndsSoon` starts 30 days before. New ones
from the same authority work beside the old ones:

```sh
deploy/make-secrets.sh --renew
make roll
```

To change a password, delete its file in `deploy/secrets/passwords` and run `make up`.
The programs get it when their containers are replaced, so run `make roll` after it.

### Programs in containers

With `SECURE=1`, or with `APPS=1` on the plain stack, `make up` also starts two indexers and one
`fanout` in containers. Docker starts them again after a crash and after a reboot, like
every other part. `make apps` replaces them by the present version of the code. `INDEXERS=4` starts
another number. `make reconcile`, `make reindex` and `make recover` use containers as well.
`make index` and `make fanout` are then refused.

To [change the index](#reindexing), the terminals are replaced by two settings in `deploy/.env`:

1. Build it: `make reindex ARGS="build -index products_v2 -mapping deploy/mappings/name-prefix.json"`
2. Add `INDEXER_NEXT_INDEX=products_v2` and run `make apps`. This starts an indexer for it beside
   the others.
3. Move searches: `make reindex ARGS="switch -index products_v2"`. The way back is open as long as
   both run.
4. To retire the old index, set `INDEXER_INDEX=products_v2`, remove `INDEXER_NEXT_INDEX`, and run
   `make apps`. Then delete the old index and its group.

## Backups

```sh
echo BACKUP_DIR=/mnt/backups/catalog >>deploy/.env   # needs SECURE=1
make up
make backup    # another one now, for example before a risky change
```

**`BACKUP_DIR` must be on another machine**, for example a network mount. A copy on this one is
lost together with it.

Postgres copies its log there all the time, at least once a minute while something changes. The
container `backup` copies the whole database once a day, checks the copy, and keeps the last 7
(`BACKUP_KEEP`) with the log since the oldest of them. If the machine is lost, about the last minute
of changes is lost with it.

Only Postgres is backed up. Kafka and Elasticsearch are filled from it again. `deploy/secrets`,
`deploy/.env` and this directory need a copy of their own. Three alerts watch the backups.
**Try a restore on another machine from time to time.** Only that shows that the
copies, the secrets and the steps are complete.

### Restore

```sh
make restore TIME="2026-01-31 12:00 UTC"   # the state at that moment
make restore                               # the last state that was archived
```

It first asks. Then it does this, and searches keep the old index until the end:

1. Stop the programs and Debezium.
2. Keep the present data under another name, copy the newest backup before `TIME`, and replay the
   log up to `TIME`.
3. Delete the change topics, the dead letters, the groups and Debezium's position.
4. Start as on the first day, with a new slot and a first copy of the tables.
5. Build a new index `products_r...`, start its indexers, check it, and move the alias.
6. Make a new backup.

The backups from after `TIME` belong to a history that no longer exists. Later restores leave them out.

Stop whatever writes to Postgres before. If the restore stops at any point, run `make restore`
again, and it goes on. On a new machine, bring back `deploy/secrets` and `deploy/.env` first.

**Never restore Postgres alone.** Its log position goes back with it, and the indexer uses that as
the version of the documents. Elasticsearch would refuse every new change to a row that it knows
from before. Searches would stay wrong without any error.

With about 4,300 products it took two and a half minutes. Most of that is starting and stopping. With more
rows, the copy, the log and the new index take longer.

## Upgrades

Change the version in the Compose file, make a backup, and:

| Part | How | Pause |
|---|---|---|
| The programs of this project | `make apps` | the partitions move, some seconds |
| Kafka, Elasticsearch, Debezium, Postgres to a small version | `make roll` | with `CLUSTER=1` one node at a time, as when a node [is stopped](#what-it-survives). Writes to Postgres fail while it restarts. Without `CLUSTER=1`, searches fail too while Elasticsearch restarts |
| Postgres to a big version, such as 17 to 18 | `make upgrade-postgres` | nothing may write to Postgres; searches go on |

`make roll` replaces every container, waits until all copies are back before it takes the next node,
and can be run again if it stops. Read the notes of each new version first. **Elasticsearch cannot go back** to an older version once
the new one has run. Kafka can, until you tell it that the upgrade is finished. A few days later, for
example for version 4.4:

```sh
docker compose -p elastic-sync-cluster-secure exec kafka /opt/kafka/bin/kafka-features.sh \
  --bootstrap-server localhost:19092 --command-config /etc/kafka/client.properties \
  upgrade --release-version 4.4
```

`make upgrade-postgres` dumps the old database, loads it into the new version, and then does steps 3
to 5 of the [restore](#restore), because the log position starts anew. The old data stays in the
volume. It expects the directory layout of the Postgres images from version 18 on. Change the version
of `backup` in the `Dockerfile` as well.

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

Of each row the topic keeps the latest event for ever and removes older ones after a day
(`cleanup.policy=compact`). An indexer whose group has no offsets fills its index by replaying
the whole topic. The latest event is enough for that: it holds the whole row, and a delete is an
event too. The disk space therefore depends on how many rows there ever were and on the
changes of about a day, not on all changes. Each partition also keeps the file that it writes to, of up to
1 GB. An index that [the reindexer](#reindexing) builds comes from Postgres and needs only the
events since its build began.

The last event of a deleted row stays, and with it what the row held (`before`). If you have to erase such
data, for example by law, this topic is one of the places to look at.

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
| Network, 429, 5xx | retried with backoff until it works; only the failed items are sent again. With several nodes, each retry goes to the next one, also if a node says nothing at all |
| Kafka is away | the indexer waits and goes on when it is back; it gives up only while it starts. It also stops if it cannot commit for a minute because the change topic is gone, or if that topic was created anew |
| Postgres is away, stops, is overloaded, or a statement takes a minute | the indexer tries again every second; it gives up only while it starts, after 30 seconds. Other errors of Postgres stop it |
| One event is malformed, or Elasticsearch cannot parse its document | dead letter; later events continue |
| Index without fields that the documents have | the indexer refuses to start and names them: [build another index](#reindexing) |
| One Elasticsearch node says that the index is missing | retried if the index exists, because then only this node's copy is not open |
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
event. Kafka removes a dead letter after 30 days, or what `DLQ_RETENTION_DAYS` says when `make up` runs.
To list them:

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
changes, and otherwise after a [heartbeat](#change-events), every 5 seconds. The
reconciler waits for that, so a check that has suspects takes several seconds even
on a quiet table. `-settle-timeout` must be at least 10s for the same reason.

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

With the [programs in containers](#programs-in-containers), Prometheus finds the indexers by name.
Otherwise it runs in a container and the indexers do not. On Linux it uses the host's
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
| `indexer_elasticsearch_nodes` | how many nodes the cluster has, 0 if none answers |
| `indexer_elasticsearch_nodes_configured` | how many nodes the indexer was given |
| `indexer_batch_duration_seconds` | from receiving a batch to committing its offsets |
| `indexer_commit_to_indexed_seconds` | from the commit in Postgres until Elasticsearch had stored the change |
| `indexer_commit_to_searchable_seconds` | from the commit in Postgres until a search found the change |
| `indexer_searchable_pending_seconds` | how long the change being measured has waited so far, 0 if there is none |
| `indexer_certificate_expiry_timestamp_seconds` | when the certificate of each `server`, and the indexer's own, ends |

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

The container `backup` serves `backup_last_success_timestamp_seconds`, the time of the last good
backup, on port 9105 inside the project's network.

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
| `KafkaCopiesMissing` | For a minute, partitions have had fewer copies than they should. Everything goes on, but losing another node now would stop it. | Start the missing Kafka node with `make up CLUSTER=1`, or [replace it](#replace-a-node). |
| `ElasticsearchNodeMissing` | For a minute, an indexer has seen fewer Elasticsearch nodes than it was given. With the cluster, everything goes on. | `make up`, with `CLUSTER=1` for the cluster, or [replace the node](#replace-a-node). Needs a running indexer. |
| `CertificateEndsSoon` | A certificate ends within 30 days. After that nothing can connect to that server. | [Renew them](#certificates-and-passwords). |
| `BackupTooOld` | There has been no good [backup](#backups) for over a day. | Read the log of `backup`. Often the directory is full or its mount is gone. |
| `LogNotArchived` | Postgres cannot copy its log. Newer changes could not be restored, and its disk fills up. | Read the log of `postgres`. |
| `BackupNotRunning` | Postgres archives its log, but the container `backup` does not run. | `make apps`. |
| `MonitoringSourceDown` | Prometheus gets no data from Kafka or Postgres, so other alerts cannot fire. | Check that the service itself runs, then `make monitoring`. |

## Tests

```sh
make test          # unit tests, need no stack
make test-alerts   # unit tests of the alert rules, need no stack
make smoke         # changes arrive in Kafka as expected
make integration   # the programs against the running stack, 10 minutes or more
make faults        # kills each part of the stack, about 40 minutes
make cluster-faults CLUSTER=1   # takes away nodes of the cluster, about two hours
make containers SECURE=1        # kills every container of the running stack, 6 minutes
make restore-test SECURE=1 BACKUP_DIR=...   # restores to earlier moments, about 15 minutes
make upgrade-test SECURE=1      # from Postgres 17, in a stack of its own, about 7 minutes
make upgrade-test SECURE=1 CLUSTER=1        # from older versions of everything, about 15 minutes
```

`make smoke` and `make integration` also run on the cluster, with `CLUSTER=1`, and on the
[secure stack](#secure-stack), with `SECURE=1 APPS=`. The tests start their own indexers, and
those in the containers would take their events, so start that stack with `make up SECURE=1 APPS=`.

`make restore-test` brings the running stack back to an earlier state and changes its
`deploy/.env`. Do not run it on data that you need. `make upgrade-test` needs the ports, so stop other
stacks first.

`.github/workflows/cluster.yml` runs the smoke test and the fault tests on it, only when
somebody starts it by hand.

`.github/workflows/ci.yml` runs the first four on every push, with the race detector and
checks of formatting and `go.mod`. Beside them it runs the smoke and integration tests and
`make containers` on the secure stack.

Do not run `make load` or `make fanout` during `make integration`. The tests remove their own
rows, indices, topics and groups, but their product events stay in the change
topic, and one of those rows cannot be indexed, so it leaves dead letters. Several
tests read the whole topic, so they get slower with every run. After the fault tests
or a long load, start with `make clean && make up`.

Rules for the tests, each from a mistake that made one pass or fail for the wrong reason:

| Rule | What enforces it |
|---|---|
| Every HTTP request has a time limit: send it with `web`, or with `askNode` to Elasticsearch | `TestRequestsHaveLimit`, part of `make test` |
| A check that takes longer than its own limit is a failure, even if it succeeds | `within` and `eventually` |
| What a test watches or compares exists before it starts | `watchAlias` ends the test; `waitConverged` waits for the alias |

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
| Debezium is frozen while it holds a change | The reconciler cannot tell, and does not report a difference. |
| `fanout` is killed and replaced, 5 times | No product is left out. |
| Debezium is stopped until its slot is lost, or its slot is dropped | `make up` refuses. The index is wrong until `make recover`, which repairs it while rows keep changing. |
| `make recover` is killed at 5 points, one after another | `make up` refuses until there is a new slot and the settings are back. The next `make recover` finishes the work. |
| `make recover` runs although nothing is wrong | Debezium keeps its connection to the slot, and no document is written. |
| A malformed event | It becomes a dead letter, the metrics and `NewDeadLetter` show it, and other events go on. |

`-outage` sets the shortest length for Elasticsearch, Debezium and Kafka. From 4 minutes
on, the Elasticsearch test also waits until `IndexerNotCatchingUp` or `NoIndexerRunning`
fires.

### Fault tests of the cluster

```sh
make up CLUSTER=1
make cluster-faults CLUSTER=1                                   # about two hours
make cluster-faults CLUSTER=1 ARGS="-run TestDiskLost"          # one of them
```

They also stop and kill containers, and delete the volumes of one machine. "Machine 2" stands
for the second Kafka node and the second Elasticsearch node together. A load that changes
rows and names, an indexer and a `fanout` run all the time.

| Fault | What must happen |
|---|---|
| Two nodes are killed and start again in another order | Every node has its old address, and every Kafka node says the same about all topics. |
| None | All topics have 3 copies on 3 nodes, and need 2 for each write. The index has 2 copies on 2 nodes. Debezium waits for all copies in use. |
| One machine is stopped, killed, frozen, unplugged, or cut off from the other machines only. Each is done to the one with the index's primary copy and to the one with Kafka's active controller, and the last three also to the one with the Elasticsearch master. Freezing and unplugging are also done to the one whose broker keeps the offsets of the indexer | Changes made afterwards become searchable while the machine is still away. |
| Each machine is killed in turn | The same. |
| A machine is killed, comes back with empty disks, and another one is killed | The same. The alerts for missing nodes fire, and stop. |
| Two of three Kafka nodes, or two of three Elasticsearch nodes, are killed | Nothing is confirmed. It goes on once they are back. |
| All six nodes are killed | Nothing is missing once they are back, and catching up takes less time than the outage did. |
| Only one of the nodes that have a topic runs, with another one that does not have it | Nothing is confirmed until a second node with the topic is back. |
| The nodes with current copies are killed, and one with an old copy starts | It neither takes writes nor answers reads. |
| A machine is killed or frozen while an index is built, and stays away for the switch | Both commands succeed, and the old index stays right for as long as its indexer runs. |
| The Elasticsearch master is killed or frozen while the alias moves back and forth | Every move succeeds. Every node says all the time that the alias points to exactly one of the two indices. |
| An Elasticsearch node is cut off from the others only, and the alias moves away and back | The reindexer does not believe the old alias on that node. |
| The same happens while the reconciler waits | It does not compare rows with the old documents on that node. |
| Each Kafka node is frozen in turn | Changes are searchable within 45 seconds, and Debezium confirms them to Postgres within another 45. |
| The same, twice, with 15 clients that read as the indexer and `fanout` do | Each reads from all partitions again within 35 seconds, from the brokers that are left. |
| Debezium is frozen while it holds a change | The reconciler cannot tell, and does not report a difference. |

Searches run all the time and may fail only for a limited time. So does the reconciler, which
may say that it cannot tell, but never report a difference. The tests with such a load end with
these checks:

- Some rows are only ever counted up by one. Every single value must be in the topic, in order.
  A value may come twice, and none may be missing.
- Every row equals its document, by the test's own comparison and by the reconciler.
- Both copies of the index hold the same documents and versions. All copies in Kafka are in
  sync again.
- No event became a dead letter, and the connector never failed.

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

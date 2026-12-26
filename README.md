# Postgres to Elasticsearch sync pipeline

[![CI](https://github.com/itsramhere/ps2es/actions/workflows/ci.yml/badge.svg)](https://github.com/itsramhere/ps2es/actions/workflows/ci.yml)

**Keeps an Elasticsearch index in step with a Postgres table of products.** Debezium reads the
Postgres log, Kafka carries the changes, and a Go indexer writes them to Elasticsearch.

[Features](#features) · [Getting started](#getting-started) · [Results](#results) · [Limitations](#limitations) · [Reference](REFERENCE.md) · [Design](DESIGN.md)

![Animation of the pipeline: a new lamp and then its new price are saved in Postgres and show up in an Elasticsearch search, and after their category is renamed, all three lamps in the results show the new name](assets/demo.gif)

<sub>A change saved in Postgres reaches Elasticsearch searches. When a category is renamed,
`fanout` updates its products, so that all of their documents get the new name.</sub>

## Features

**Sync**
- Every committed insert, update and delete reaches the index.
- Repeated, late and reordered events do no harm. A document never goes back to an older
  version of its row, and a deleted product does not come back.
- Documents hold the name and description of the product's category and brand. When one of
  these changes, all documents that show it follow.

**Reliability**
- Catches up after a crash or an outage of any part, once all parts run again
  ([exceptions](DESIGN.md#known-limits)).
- A change that can never be indexed goes to a dead-letter topic. The others go on.
- A reconciler compares every row with its document and repairs what differs.
- Optional [cluster](REFERENCE.md#cluster) of three Kafka and three Elasticsearch nodes.
  Losing any one of each loses no committed change, and the rest go on.

**Operations**
- Zero-downtime reindexing: builds a second index while searches and writes go on, then
  moves the alias.
- Optional [secure stack](REFERENCE.md#secure-stack): encrypted connections, and an account with
  limited rights for every program. The programs run in containers and come back by themselves.
- [Backups](REFERENCE.md#backups) of Postgres, a restore to any minute that also rebuilds
  everything behind it, and tested steps for [upgrades](REFERENCE.md#upgrades).
- Optional Grafana dashboard and Prometheus alerts. The alerts are not sent anywhere.

![Animation: cluster nodes are killed, the secure stack refuses requests, a killed indexer restarts, and a restore brings deleted rows back](assets/features.gif)

<sub>Cluster, secure stack, containers and restore. From real runs, with output and waits shortened.</sub>

## How it works

```mermaid
flowchart LR
    loadgen([load generator]) --> pg[(Postgres)]
    pg -- write-ahead log --> dbz[Debezium]
    dbz --> topic[[Kafka topic<br>6 partitions]]
    topic --> ix1[indexer] --> v1[(products_v1)]
    topic -. while the index is replaced .-> ix2[indexer] -.-> v2[(products_v2)]
    ix1 --> dlq[[dead-letter topic]]
    v1 --> alias{{alias products_read}} --> search([searches])
    v2 -.-> alias
    dbz --> refs[[topics of categories<br>and brands]] --> fan[fanout]
    fan -- touches the products --> pg
    pg -. names and descriptions .-> ix1
    pg --> rec[reconciler]
    v1 --> rec
    rec -- touches the row --> pg
    pg --> re[reindexer] -.-> v2
```

1. Debezium sends each committed change to Kafka, keyed by the row's primary key.
2. The `indexer` writes the changes to Elasticsearch in batches, with the log position of
   each change as the document's version. It adds the names and descriptions of category
   and brand, which it reads from Postgres. To scale, start more of them.
3. When a category or brand changes, `fanout` updates each of its products without changing
   any value. Debezium sends these products again, and the indexer writes their documents
   with the new name.
4. Searches go through the alias `products_read`, which hides deleted products.
5. The `reconciler` checks the index against the table, and the `reindexer` replaces the
   index. `loadgen` makes test traffic.

[DESIGN.md](DESIGN.md) explains the parts, the guarantees and the design decisions.

## Getting started

You need Docker with Compose 2.24.4 or newer, Go 1.27, `make`, `bash`, `curl` and `jq`.
The stack uses about 4 GB of memory, 5 GB with the monitoring.

### Plain stack

```sh
make up      # start everything; returns once the connector is streaming
make smoke   # check that changes arrive in Kafka as expected
make index   # run the indexer until Ctrl-C (use other terminals for the rest)
make fanout  # pass on changes of categories and brands, until Ctrl-C
make load    # generate traffic (30s by default)
curl -s 'localhost:9200/products_read/_search?q=category:toys&size=3' | jq
make down    # stop and keep the data; make clean deletes it
```

<details>
<summary>Try a category rename</summary>

Keep `make index` and `make fanout` running, and run `make load` once first, which creates
the category `toys`. Its products are then found under the new name:

```sh
docker compose -f deploy/docker-compose.yml exec postgres \
  psql -U postgres catalog -c "UPDATE categories SET name = 'Games' WHERE code = 'toys'"
curl -s 'localhost:9200/products_read/_search?q=category_details.name:games&size=3' | jq
```

</details>

For a stack from before categories and brands had tables, read [upgrading](REFERENCE.md#upgrading).

### Cluster

```sh
make down && make up CLUSTER=1   # same ports; needs Docker Engine 25 or newer
```

With `CLUSTER=1`, the commands above work on three Kafka and three Elasticsearch nodes. They
need about 5 GB of memory after the start and 8 GB under load. Read [cluster](REFERENCE.md#cluster).

### Secure stack

```sh
make down && make up SECURE=1   # same ports; needs Docker Engine 26 or newer
```

Every connection is encrypted, every program has its own account, and the indexers and
`fanout` run in containers. Read [secure stack](REFERENCE.md#secure-stack) first.

## Usage

| Command | What it does |
|---|---|
| `make reconcile` | [Compare](REFERENCE.md#reconciler) the index with the table; `ARGS="-repair"` also repairs |
| `make recover` | Replace a [lost replication slot](REFERENCE.md#a-lost-replication-slot) and repair the index |
| `make reindex ARGS="..."` | [Build another index or switch to it](REFERENCE.md#reindexing) |
| `make backup SECURE=1` / `make restore SECURE=1` | [Back up](REFERENCE.md#backups) Postgres, or bring everything back; both need `BACKUP_DIR` |
| `make roll` / `make upgrade-postgres` | [Upgrade](REFERENCE.md#upgrades) the containers, or the data of Postgres |
| `make monitoring` | Start the [dashboard and alerts](REFERENCE.md#monitoring), at http://localhost:3000 |

[REFERENCE.md](REFERENCE.md) has the options, the [ports](REFERENCE.md#ports) and the rest.

## Results

| Indexers (6 partitions) | 1 | 2 | 4 |
|---|---|---|---|
| Events indexed per second, from a backlog | 826 | 1,369 | 1,698 |

| Load, operations/s (1 indexer) | 50 | 200 |
|---|---|---|
| Delay from commit to search, p50 | 0.6 s | 0.7 to 0.9 s |
| Delay from commit to search, p99 | 1.1 s | 1.3 to 1.6 s |

A new name for a category of 10,000 products was in all its documents after 20 seconds, at
the default limit of 500 products a second.

At 400 and 600 operations/s, one indexer kept up in one of two runs, and at 800 in none. These numbers
are from a small 4-core virtual machine that ran everything at once, so they are not a general capability
claim. [BENCHMARKS.md](BENCHMARKS.md#benchmark-results) has all results and what they depend on.

The [fault tests](BENCHMARKS.md#fault-results) stop and kill each part of the stack while
rows keep changing. In all 18 cases, no difference between table and index was found.

## Testing

```sh
make test          # unit tests, no stack needed (also: make test-alerts)
make smoke         # changes arrive in Kafka as expected
make integration   # the programs against the running stack, 10 minutes or more
make faults        # kills each part of the stack, about 40 minutes
make bench         # throughput and delay, about an hour
make cluster-faults CLUSTER=1   # takes away nodes of the cluster, about two hours
```

GitHub runs the unit, smoke and integration tests on every push, the last two also on the secure stack.
More tests [kill the containers, restore backups and upgrade](REFERENCE.md#tests) it. `make faults` and
`make cluster-faults` stop containers, so use the stack for nothing else meanwhile. Read
[tests](REFERENCE.md#tests), [fault tests](REFERENCE.md#fault-tests) and
[benchmarks](REFERENCE.md#benchmarks) before the longer ones.

## Project structure

```
cmd/          indexer, fanout, loadgen, reconciler, reindexer, backup
internal/     shared Go packages
deploy/       Compose files, setup, accounts, backup and restore, monitoring
migrations/   Postgres schema
test/         tests against the stack, and the benchmarks
benchmarks/   raw benchmark results
assets/       the two GIFs
```
[Full layout](REFERENCE.md#layout).

## Limitations

- Everything runs on one computer. The cluster survives the loss of a node, not of that
  computer. For that there are the backups.
- Without `SECURE=1` it is for local development only: no real passwords and no encryption.
- It has not run with real traffic, and no alert reaches a person.
- One Postgres and one Debezium, also with the cluster.
- The index is behind the table, by about a second under normal load.
- `TRUNCATE` is not supported. Use `DELETE`, or run the reconciler with `-repair`.
- If Debezium is away until Postgres has kept 2 GB of log, changes never reach Kafka. An
  operator then has to run `make recover`, which repairs the index and deletes no data.

<details>
<summary>More limitations</summary>

- Changes of one transaction do not appear together.
- A new column needs code.
- A changed category or brand reaches its products one after another, not all at once.
- The change topics keep the last event of every row, also of deleted ones.

</details>

[All known limits](DESIGN.md#known-limits).

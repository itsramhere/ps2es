# Design

What the pipeline guarantees, what it is made of, why it is built this way, and where it
stops. [README.md](README.md) is the overview, and [REFERENCE.md](REFERENCE.md) says how to
use each part.

## Guarantees

**What it guarantees**

- Every committed insert, update and delete reaches the index, also after a crash or an
  outage of any part, once all parts run again. Changes are delivered at least once. The
  [known limits](#known-limits) name the exceptions.
- Repeated, late and reordered events do no harm. A document never goes back to an older
  version of its row, and a deleted product does not come back.
- A change that can never be indexed is kept in a dead-letter topic, and an alert says so.
  The other changes go on.

**What it does not guarantee**

- The index is behind the table, by about a second or two under normal load. A search
  right after a commit does not find the change yet.
- Changes of one transaction do not appear together. Each row arrives by itself.

## Parts

| Part | Task |
|---|---|
| Debezium | Reads each committed change from the Postgres log and sends it to Kafka. The key is the row's primary key. |
| `indexer` | Writes the changes to Elasticsearch in batches. Every document carries the log position of its change as its version. To scale, start more of them. |
| `reconciler` | Compares every row with its document. On request it makes Debezium send wrong and missing ones again, and hides documents without a row. |
| `reindexer` | Copies the table into a second index, checks it, and moves the alias that searches use. |
| `loadgen` | Inserts, updates, deletes and re-inserts products. |
| Prometheus and Grafana | Show the delays, the backlog and the dead letters, and raise the alerts. Optional. |

The four programs are in Go, with the standard library and small clients for Postgres,
Kafka and Prometheus. Postgres, Debezium, Kafka and Elasticsearch run in Docker.

## Design decisions

**Read the Postgres log.** An application that writes to both stores leaves them different
when one write fails. Polling `updated_at` misses deletes, and can miss a transaction that
commits late. The log holds every committed change in order. The price is more parts to
run, and a replication slot that keeps log on the Postgres disk while Debezium is away.
The slot is therefore [limited to 2 GB](REFERENCE.md#change-events).

**Kafka between the two, with the primary key as message key.** Elasticsearch can be away
for hours without any effect on Postgres, and a new index can be filled from the topic.
All changes to one row are in one partition, in order. The price is that the number of
partitions is fixed once the topic holds data, because another number would move rows to
other partitions.

**The log position is the document's version.** Elasticsearch refuses a write whose
version is not higher than the stored one, so a repeated or late event cannot undo a newer
one. A timestamp would not do: two changes can carry the same one, and clocks move. The
price is that positions are only comparable within one Postgres cluster. After moving to
another one, the index has to be built again.

**Copied rows get version 1.** Rows from the first snapshot and from the reindexer lose
against any live change, whichever comes first. The current log position looks like the
better choice but is wrong: a transaction that was open during the copy may have logged
its change at a lower position, and its change would then be refused for good.

**A delete writes a small document.** `{"id": 7, "deleted": true}` keeps the version of
the delete, and the alias hides it. Elasticsearch forgets the version of a really deleted
document after a minute, and a late update could then bring the product back. The price is
that these documents stay in the index.

**Write first, then commit the offsets.** The indexer commits a batch only when every
event in it is indexed, superseded or in the dead-letter topic. A crash repeats a batch
and never skips one, and the versions make the repetition harmless. Kafka's transactions
would not help, because they do not cover Elasticsearch.

**Set a bad event aside, but stop on a bad index.** An event that is malformed or whose
document Elasticsearch cannot parse goes to the dead-letter topic, so that it does not
block the rows behind it. A missing index or a wrong mapping would send every event there,
so the indexer stops instead.

**The whole old row in the log.** With `REPLICA IDENTITY FULL`, a large value that did not
change is still in the event. By default Debezium would send a placeholder, and the
indexer would need another read to complete the document. The price is more log and update
events that are about twice as large.

**A repair goes the normal way.** The reconciler does not write product data to
Elasticsearch. It touches the row, and the change goes through Debezium, Kafka and the
indexer with a proper version. A direct write would need a second way to choose versions,
and could race with the indexer. The price is that a repair needs a running pipeline.

**A new index is copied from Postgres.** Replaying the topic would take longer the older
the topic is, and copying the old index would copy its errors too. The new index gets its
own consumer group, whose start is noted before the copy begins, so no change falls
between the two. [Why no change is lost](REFERENCE.md#why-no-change-is-lost) has the
argument.

## Known limits

- **One of each.** There is one Kafka broker and one Elasticsearch node, both on one
  machine. The fault tests kill processes, not machines or disks. Losing the volume of
  Kafka or Postgres means starting again with `make clean && make up`.
- **`TRUNCATE` is not supported.** Debezium does not send it, so the documents stay. Use
  `DELETE`, or run the reconciler with `-repair` afterwards.
- **A long outage of Debezium needs a new start.** After 2 GB of log, Postgres drops the
  replication slot, and changes are lost to the pipeline. An alert fires at half of that.
- **One Postgres cluster.** After moving to another one, build the index again.
- **A new column needs code.** The table and the document are fixed in `internal/cdc` and
  `internal/transform`.
- **The change topic only grows.** Its events are kept for ever, and only `make clean`
  gives the space back.
- **Nothing supervises the indexers.** They run on the host. If one stops, start it again.
- **No security.** There are no real passwords and no encryption, and all ports are bound
  to 127.0.0.1. The stack is for local development.
- **Only tested on Linux.** Docker Desktop on macOS or Windows, and WSL, should work with
  the settings [described in the reference](REFERENCE.md#monitoring), but nobody has tried
  them.
- **Checks read everything.** The reconciler, and the reindexer with it, read the whole
  table and the whole index each time.

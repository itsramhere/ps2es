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
- When the name or description of a category or brand changes, the document of every
  product that refers to it gets the new one, once `fanout` runs.

- With the [cluster](REFERENCE.md#cluster), all of this also holds if one Kafka node and one
  Elasticsearch node go away for good, with their disks. Changes go on reaching the index
  meanwhile, after a pause.

**What it does not guarantee**

- The index is behind the table, by about a second under normal load. A search
  right after a commit does not find the change yet.
- Changes of one transaction do not appear together. Each row arrives by itself. While a
  changed category is passed on, some of its products show the old name and some the new.

## Parts

| Part | Task |
|---|---|
| Debezium | Reads each committed change from the Postgres log and sends it to Kafka. The key is the row's primary key. |
| `indexer` | Writes the changes to Elasticsearch in batches. Every document carries the log position of its change as its version. It takes the names and descriptions of category and brand from Postgres. To scale, start more of them. |
| `fanout` | Touches every product of a category or brand that has changed, so that its document is written again. |
| `reconciler` | Compares every row with its document. On request it makes Debezium send wrong and missing ones again, and hides documents without a row. |
| `reindexer` | Copies the table into a second index, checks it, and moves the alias that searches use. |
| `loadgen` | Inserts, updates, deletes and re-inserts products. On request it also changes categories and brands. |
| `backup` | Copies Postgres once a day, checks the copy, and removes old ones. Only with `BACKUP_DIR`. |
| Prometheus and Grafana | Show the delays, the backlog and the dead letters, and raise the alerts. Optional. |

The six programs are in Go, with the standard library and small clients for Postgres,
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

**A changed category touches its products.** The document of a product also depends on two
other rows, and its version can come from only one log position. The highest of the three
would not do: if a product moves from a category that has just changed to an old one, the
document with the new category would get the lower version and be refused. So the version
stays that of the product's own change, and `fanout` makes such a change for every product
that a new name concerns. The price is one update and one event for each of these
products. Triggers would do the same inside the application's transaction, and would make
renaming a large category slow. A join of the topics in memory would need a copy of the
tables in every indexer.

**The indexer looks the names up after it has received the events, and keeps none.** When
the touch of a product arrives, the new name was committed before it. A lookup after that
sees the new name or a later one, never an older one. A name kept from the batch before
could be older, and nothing would correct it. The lookup is one query for each batch. The
price is that indexing waits while Postgres is away.

**`fanout` waits for locked rows, and stops for a full slot.** It touches 100 products in a
transaction and leaves out those that another transaction has locked. Then it waits for
each of these by itself, holding no other lock, so it cannot be part of a deadlock. Leaving
one out for good would be wrong, because the transaction that has locked it may roll back.
Its touches add to the log that Debezium has to read. It therefore pauses while the
replication slot has used half of the log that it may keep.

**A repair goes the normal way.** The reconciler does not write product data to
Elasticsearch. It touches the row, and the change goes through Debezium, Kafka and the
indexer with a proper version. A direct write would need a second way to choose versions,
and could race with the indexer. The price is that a repair needs a running pipeline. Like
`fanout`, it waits while the replication slot has used half of the log that it may keep.

**A lost slot is replaced, and the index repaired.** When Postgres has dropped log that
Debezium had not read, Debezium gets a new slot and does not copy the tables again. Copied
rows would have version 1 and replace no document, and would say nothing about deleted
rows. The reconciler starts once the new slot is there, so it sees in the rows every change
that the slot does not deliver. A new index would also be right, but would need a second
indexer and a switch, and would write every row instead of those that differ.
[A lost replication slot](REFERENCE.md#a-lost-replication-slot) says how to do it.

**A new index is copied from Postgres.** Replaying the topic would take longer the older
the topic is, and copying the old index would copy its errors too. The new index gets its
own consumer group, whose start is noted before the copy begins, so no change falls
between the two. [Why no change is lost](REFERENCE.md#why-no-change-is-lost) has the
argument.

**In the cluster, two nodes have every change before anybody counts on it.** Every topic has
three copies, and Kafka confirms a write once two brokers have it. This includes the topics
in which Kafka and Debezium keep their positions. Elasticsearch answers a write once every
copy in use has it, and the indexer commits its offsets only then. So whatever one node
takes with it, another has. The price is time for every write, and three times the disk
space in Kafka.

This is weaker for Elasticsearch after a loss. If the node with one of the two copies goes, writes
go on with the other copy alone, until the third node has a new one. That starts after a minute.
If the disk with the only copy is lost in that time, the index is gone. Postgres and
Kafka still have everything, but the index must be [built again](REFERENCE.md#reindexing).

**In the cluster, a copy that has missed writes never takes over.** It is not used in place of
a current one, even if it is the only one there. If two of three nodes are gone, Kafka takes
no writes and Elasticsearch has no master. The pipeline then waits, and changes wait in
Postgres. The price is that somebody has to bring a node back.

**A client leaves a node that says nothing.** A killed node closes its connections. A frozen
or unplugged one does not, and a request to it would hang. While a request to one of
several Elasticsearch nodes runs, the client asks the same node for a sign of life. After
two that do not come, it sends the request to the next node. A time limit for the
request itself would not do: a slow node under load would get the same work again from
every retry. The programs ask Kafka every 5 seconds which brokers there are, and go to another
broker if no answer comes within 3. The Kafka client leaves a broker that the others no longer
name.

**Each node of the cluster keeps its address.** Docker gives a container that starts the
lowest free address, so two nodes that were away together can swap theirs. Kafka does not
check which broker answers it. In a test, one broker then talked to the wrong one for minutes,
did not learn who leads which partition, and still answered with what it knew before. So
`deploy/cluster.yml` fixes the addresses. On real machines, do not reuse the address of a
broker for another one.

**A missing index must be missing in the whole cluster.** The indexer stops for good when
its index is gone. A node also reports that when it merely has no open copy, or was cut off when
the index was made. So the indexer first looks for a node that is in touch with the master, and
asks that one. The reconciler does the same before it reads what it may report as a
difference, and the reindexer before it reads where the alias points.

**A restore starts everything after Postgres anew.** The version of a document is a log position,
and a restored Postgres goes back to a lower one. Elasticsearch would refuse every new change of a
row that it knows from before, and that refusal is what normally makes repeated events harmless, so
nothing would show it. Keeping the topics and the index would save time but leave searches wrong. So
only Postgres is backed up, and [a restore](REFERENCE.md#restore) makes new topics and a new index.

**The secure stack is an option, not the default.** Trying the pipeline should take one command,
and tests with plain connections are easier to follow. Both use the same Compose file, and
`deploy/secure.yml` only adds to it.

## Known limits

- **One of each, by default.** There is one Kafka broker and one Elasticsearch node. Losing
  the volume of Kafka means starting again with `make clean && make up`, and losing that of
  Postgres means a [restore](REFERENCE.md#restore).
- **The cluster runs on one computer.** Its tests take away nodes and their disks, not
  hardware. Kafka confirms a write once two nodes have it in memory, and writes it to disk
  later. If the computer itself loses power, all three can lose the same last changes.
  Three real machines would have to lose power at once.
- **One Postgres and one Debezium, also in the cluster.** While one of them is away, changes
  wait.
- **A frozen or unplugged node stops changes for a while.** The others notice it after up to
  30 seconds, and Elasticsearch needs up to a minute and a half if it was the master.
  [The reference](REFERENCE.md#what-it-survives) has the times.
- **Old answers from Elasticsearch.** A node that is cut off from the others, but not from
  its clients, goes on answering searches from the copy that it has. A node that was frozen can
  do so for a moment when it wakes up. The setting `cluster.no_master_block: all` would stop
  that after half a minute. It also makes every node close its copies when the master goes away.
  In our tests searches then failed for over a minute, and some writes were answered with
  "no such index". So it is not used.
- **An abandoned request can still arrive.** A program leaves a node that has frozen, and does the
  same on another one. When the frozen node wakes up, it may still carry out the first request.
  For documents this changes nothing, because of their versions. A move of the alias also has no
  effect then, unless somebody has moved the alias back in the meantime. After more than one
  switch during an outage, look at the alias once all nodes are back.
- **`TRUNCATE` is not supported.** Debezium does not send it, so the documents stay. Use
  `DELETE`, or run the reconciler with `-repair` afterwards.
- **A long outage of Debezium needs `make recover`.** After 2 GB of log, Postgres drops the
  replication slot, and the changes in between never reach Kafka. An alert fires at half of
  that. The recovery repairs the index, but the change topic stays without these changes.
- **A very large category blocks other changes.** Changes of categories and brands are
  passed on one after another in each `fanout`, at 500 products a second in all. The
  reconciler and the switch to another index wait for them.
- **A small gap in time.** Postgres sends a commit to Debezium an instant before other
  sessions can see it. If a touch crossed the whole pipeline within that instant, its
  document would get the old name. This has not been seen, and the reconciler would find
  it. With synchronous replicas the instant is longer.
- **One Postgres cluster.** After moving to another one, build the index again.
- **A new column needs code.** The table and the document are fixed in `internal/cdc` and
  `internal/transform`.
- **The change topics keep deleted rows.** Of each row that ever existed they keep the last
  event, also after its delete, so that an index can be filled from them. That event holds what
  the row held.
- **Security is optional.** Without `SECURE=1` there are no real passwords and no encryption, and
  nothing starts the indexers and `fanout` again. That stack is for local development.
- **What the secure stack leaves open.** Grafana, Prometheus and the exporters have no login. The
  secrets are plain files, readable by their owner and root. Whoever may use Docker on the computer
  may read everything.
- **A restore loses the end of the log.** Postgres copies its log at least once a minute. What was
  committed after the last copy is gone if its disk is lost.
- **A restore and a new big version of Postgres rebuild everything.** The first copy of the tables
  and the new index read every row. Nothing may write to Postgres until then.
- **Only tested on Linux.** Docker Desktop on macOS or Windows, and WSL, should work with
  the settings [described in the reference](REFERENCE.md#monitoring), but nobody has tried
  them.
- **Checks read everything.** The reconciler, and the reindexer with it, read the whole
  table and the whole index each time.

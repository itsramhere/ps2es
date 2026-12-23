# Fault and benchmark results

What happened when parts of the stack failed, and how fast the pipeline was.
[README.md](README.md) has the short version.

## Fault results

`make faults` stops and kills each part of the stack while rows keep changing. At the end
of each test, the test compares every row with its document field by field, and then the
reconciler does the same with its own code. **In all 18 cases below, both found no
difference.**

These are the measurements of one run of the whole suite, and one more run for the outages
of five minutes, on the [machine of the benchmarks](#benchmark-results). Three connections
made roughly 100 to 130 changes a second in all, and one indexer ran unless the table says
otherwise. A change is one transaction, which makes one or two events. "In step after" is
the time from the last change until all rows matched.

The three lines about `fanout` come from a later run of the whole suite, on a slower
machine. All other cases with outages of 30 seconds passed again in that run, now with
categories and brands being renamed as well. The outages of five minutes were not repeated.

| Fault | What happened | Changes during the test | In step after |
|---|---|---|---|
| 10 indexers killed in the middle of a write, and replaced | Kafka waits 10 s before it gives the partitions of a dead indexer to another one, which explains most of the time on the right | 12,288 | 11.1 s |
| Indexers join and leave, between 1 and 4, three times | The partitions moved each time | 8,727 | 1.1 s |
| Elasticsearch stopped for 30 s | 5,927 events waited. All were indexed 32 s after its start began | 8,134 | 1.2 s |
| Elasticsearch killed for 30 s, and one of two indexers with it | 5,971 events waited, indexed after 38 s | 9,192 | 1.1 s |
| Elasticsearch stopped for 5 min | 58,996 events waited, indexed after 43 s. `IndexerNotCatchingUp` fired | 45,259 | 2.9 s |
| Elasticsearch killed for 5 min, and one of two indexers with it | 59,569 events waited, indexed after 41 s. `NoIndexerRunning` fired | 45,219 | 3.1 s |
| Debezium stopped until `DebeziumNotReading` fired, more than a minute | The log that Postgres kept for it grew from 13,474 KiB to 53,773 KiB | 12,976 | 2.1 s |
| Debezium killed until the alert fired | It grew from 869 KiB to 41,334 KiB | 13,306 | 1.2 s |
| Kafka stopped for 30 s | The indexer waited and went on by itself | 5,502 | 3.2 s |
| Kafka killed for 30 s | The same | 7,640 | 0.8 s |
| Kafka killed after a batch was written, before its offsets were committed | The indexer committed them when Kafka was back | 7,543 | 0.7 s |
| Kafka killed before a dead letter was sent | The dead letter arrived when Kafka was back | 7,479 | 1.1 s |
| Postgres stopped for 5 s | Debezium connected again | 1,499 | 0.6 s |
| Postgres killed for 5 s | The same | 2,264 | 0.7 s |
| Postgres stopped for 5 s while `fanout` was in the middle of a category | 600 of 3,000 documents had the new name when Postgres went away. All had it in the end | 1,353 | 0.5 s |
| Postgres killed for 5 s in the same way | 500 of 3,000, then all | 2,082 | 1.1 s |
| 5 `fanout` processes killed while they worked, and replaced | Kafka waits 10 s before it gives the partitions of a dead one to another | 5,761 | 12.0 s |
| A malformed event | It went to the dead-letter topic, `NewDeadLetter` fired, and the other events went on | 1,263 | 0.8 s |

The times until the backlog was indexed include the start of Elasticsearch. They do not
show how fast the indexer is, because the rows of these tests are easier to index than
those of the benchmark. [Fault tests](REFERENCE.md#fault-tests) says how to repeat this.

## Benchmark results

`make bench` made these numbers ([how to run it](REFERENCE.md#benchmarks)).
**They describe one small virtual machine, not the pipeline in general.** It has 4 cores
(Intel Xeon, 2.1 GHz) and 16 GB of memory, runs Linux, and carried every part at once:
Postgres, Debezium, Kafka, Elasticsearch with a heap of 512 MB, the indexers, the load and
the measurement. The monitoring was off. Each point was measured three times, in a new
random order each time and after a warm-up. The tables give the median and the range.

### Throughput

A run gives a new index and a topic with 40,000 waiting events to indexers that start from
nothing. The events are real ones: the load generator changed the table (36% inserts, 36%
updates, 18% deletes, 9% re-inserts), and Debezium's events were copied, 6.5 KB each on
average. The clock starts when all indexers have joined the group and all partitions are
assigned. It stops when the last offset is committed. Only events committed in that time
count. The end is noticed up to 0.2 s late, in runs of 6 to 54 s. After each run, the
version of every document and whether it is deleted are checked against the events. All 45
runs passed.

The baseline has the defaults: batches of up to 1000 events, bulk requests of up to 5 MiB,
6 partitions and one indexer.

| Change to the baseline | Events/s | Range | Events in a batch | Cores used by Elasticsearch |
|---|---|---|---|---|
| None | 826 | 817 to 845 | 930 | 1.2 |
| `-batch-records 10` | 799 | 738 to 801 | 10 | 1.3 |
| `-batch-records 100` | 833 | 780 to 838 | 95 | 1.2 |
| `-batch-records 5000` | 854 | 802 to 896 | 930 | 1.2 |
| `-batch-bytes` 1 MiB | 849 | 823 to 872 | 930 | 1.2 |
| 1 partition | 865 | 805 to 879 | 158 | 1.2 |
| 12 partitions | 810 | 805 to 848 | 930 | 1.2 |
| 2 indexers | 1,369 | 1,369 to 1,454 | 488 | 2.0 |
| 4 indexers | 1,698 | 1,653 to 1,895 | 242 | 2.4 |
| 1 partition, 2 indexers | 806 | 784 to 822 | 158 | 1.2 |
| 2 partitions, 4 indexers | 1,299 | 1,277 to 1,400 | 157 | 1.9 |
| 4 partitions, 4 indexers | 1,844 | 1,751 to 1,935 | 163 | 2.5 |
| 12 partitions, 4 indexers | 1,713 | 1,581 to 1,900 | 471 | 2.6 |
| Descriptions of 10,000 different words | 2,778 | 2,625 to 3,038 | 930 | 1.3 |
| The same, 4 indexers | 3,929 | 3,906 to 4,274 | 242 | 2.3 |

The raw results are in [`benchmarks/results.jsonl`](benchmarks/results.jsonl). One more round,
a few hours later on a fresh stack, shows how far to trust the ranges
([`benchmarks/repeat.jsonl`](benchmarks/repeat.jsonl)). It led to the same conclusions, but
some values lay outside the ranges above. Throughput differed from the medians by up to
17%, and batches of 10 were then 19% slower than the baseline.

**One indexer is limited by one thread of Elasticsearch.** An indexer sends one bulk
request at a time, and Elasticsearch works on it in one thread. In the baseline that
thread was busy 93% of the time, while the whole machine was 44% busy and the indexer
itself used less than a tenth of a core.

**The thread builds the full-text index of the description.** With a mapping that leaves
the description out of the index, one indexer reached 8,017 events/s
([experiments](#experiments)). The load generator makes this harder than real text would.
It invents every word of its 4 KB descriptions, so nearly all of them are new to the
index. With a vocabulary of 10,000 words, the same pipeline was 3.4 times as fast. Take
the absolute numbers as those of a hard case.

**The batch size hardly matters, unless it is very small.** From 10 to 5000 events, the
medians are within 7% of each other, and only for batches of 10 does the range not overlap
with that of the baseline. The work is in the documents, not in the requests. The limits
also do not always apply. One fetch from Kafka brings at most 1 MiB for each partition, the
default of the client library, which is about 155 of these events. So 6 partitions give
batches of 930 events whatever `-batch-records` says above that, and one partition gives
158. The documents of a batch of 930 have 3.2 MiB, so `-batch-bytes` splits it only below
that size.

**More indexers help, up to one for each partition.** Two were 1.7 times as fast as one,
and four 2.1 times. A second indexer on a topic with one partition does nothing, and four
on two partitions are as fast as two. Partitions alone change nothing for one indexer.
With four indexers, the results for 4, 6 and 12 partitions are too close to tell apart.
Why four are not four times as fast is only partly explained. Each event took 12% more
time in the write threads of Elasticsearch, and merging and refreshing need the same four
cores. But the machine was still 27% idle, and what kept it from using the rest is not
known.

### Delay until a change can be found

The load generator changes the real table for 70 seconds at a fixed rate, and one indexer
with the defaults keeps an index up to date. The first 10 seconds are not counted. Ten
operations make eleven changes, because a re-insert is two. **Every** change of the other
60 seconds is measured, from its commit in Postgres until a search returns it or a newer
version of its row.

The whole benchmark ran twice, each time on a fresh stack, and the two runs differ a lot.
Both are shown, with three rounds each. The raw results are in
[`benchmarks/delay-1.jsonl`](benchmarks/delay-1.jsonl) and
[`benchmarks/delay-2.jsonl`](benchmarks/delay-2.jsonl).

| Load, operations/s | p50, first stack | p99, first stack | p50, second stack | p99, second stack |
|---|---|---|---|---|
| 50 | 0.61 s (0.61 to 0.61) | 1.12 s (1.12 to 1.13) | 0.62 s (0.62 to 0.64) | 1.14 s (1.14 to 1.16) |
| 200 | 0.73 s (0.72 to 0.74) | 1.31 s (1.29 to 1.33) | 0.89 s (0.89 to 0.90) | 1.64 s (1.58 to 1.77) |
| 400 | 1.06 s (1.00 to 1.22) | 2.15 s (1.89 to 2.41) | fell behind | |
| 600 | 2.55 s (1.95 to 3.28) | 5.48 s (3.41 to 6.20) | fell behind | |
| 800 | fell behind | | fell behind | |
| 200, index refreshed every 200 ms | 0.21 s (0.20 to 0.21) | 0.36 s (0.35 to 0.37) | 0.24 s (0.23 to 0.25) | 0.44 s (0.43 to 0.47) |

"Fell behind" means in every round. More changes arrived than one indexer could index, and
the delay grew during the minute, so a percentile would only tell how long the test was. On
the first stack it grew by 3 to 4 seconds at 800. On the second it grew by 6 to 10 seconds
at 400, and by 28 to 72 seconds above that.

**Elasticsearch is not equally fast after every start.** On the second stack it used 1.7
times as much CPU time for the same load of 200 operations/s, from the first minute on. The
other parts used about as much as before. To test this, Elasticsearch was restarted three
times and given the same load of 400 operations/s each time. The p50 was 1.14 s, 9.00 s and
1.08 s ([`benchmarks/restarts.jsonl`](benchmarks/restarts.jsonl)), and the slow process
fell behind. Why some processes are slower is not known. The conclusion is that one indexer
keeps up with 200 operations/s in every run, and with 400 to 600 only in some.

One round at 800 on the first stack gave no result, so that value has two rounds. The
index had all changes, but the benchmark's searches stopped showing new ones. The cause
was not found, and nine more runs at 800 did not show it again.

The time goes to three stages. These are medians for one change at each stage on the first
stack, so they do not add up exactly:

| Load, operations/s | Commit to Kafka | Commit to stored in Elasticsearch | Stored to found by a search | Mean time of one refresh |
|---|---|---|---|---|
| 50 | 45 ms | 66 ms | 538 ms | 23 ms |
| 200 | 35 ms | 57 ms | 661 ms | 98 ms |
| 400 | 29 ms | 58 ms | 989 ms | 289 ms |
| 600 | 30 ms | 73 ms | 2,426 ms | 1,038 ms |
| 200, index refreshed every 200 ms | 36 ms | 58 ms | 142 ms | 28 ms |

**Most of the delay is the wait for the next refresh.** Elasticsearch refreshes once a
second by default, so a change waits about half a second under light load. The rest is
short: a change is stored after about 60 to 70 ms. A refresh every 200 ms cut the median
of the whole from 0.73 to 0.21 s. The default stays, because a second is enough for a
catalogue.

**Debezium asks for changes every 50 ms.** Its own default for `poll.interval.ms` is 500,
and a change then waited about half a second in the median, and up to a second, before it
reached Kafka. In runs that took turns, 50 ms cut the median of the whole from 1.25 to
0.76 s, and the machine was 48% busy instead of 41% ([experiments](#experiments)). The
delay runs in `results.jsonl` and `repeat.jsonl` are from before this change, with 500 ms.

**Under heavy load the refresh becomes slow.** It has to write out all new text, and at
600 operations/s one refresh took a second itself. This is the same limit as in the
throughput runs.

**How exact this is.** The benchmark reads every event from Kafka for the time of its
commit, and asks the index every 20 ms for the writes that it has not seen yet. A change
is therefore noticed late, never early. The error is at most the time from one question to
the next answer: about 25 ms in the median, and 30 to 70 ms at the 99th percentile. The
commit time is rounded down to a millisecond. Postgres and the benchmark use the clock of
the same machine. As a check, the mean delay until a change is stored agreed with the
indexer's own metric to within 13 ms in all runs that kept up. That metric
is not used for the table: its buckets are too coarse for a p99, and for searches it
follows only about one change a second.

### Names of categories and brands

The results above are from before documents had the details of category and brand. The
machine was much slower when these were added, so the old numbers cannot be compared with
new ones. Instead, an indexer from before and one from after ran side by side on the same
topic, each into its own index, for 33 seconds, five times. Both shared the machine, so
its speed affected both alike.

| Events indexed in 33 s | 1 | 2 | 3 | 4 | 5 | Sum |
|---|---|---|---|---|---|---|
| Before | 6,710 | 8,236 | 6,710 | 7,210 | 7,436 | 36,302 |
| After | 6,860 | 6,562 | 6,049 | 9,960 | 8,356 | 37,787 |

**No cost was found.** Single runs differ by up to 38% in either direction, so a small cost
could be hidden. None is expected: Postgres took 0.15 ms for the lookup of a batch, and a
batch takes seconds in Elasticsearch.

**A new name for a category of 10,000 products was in all documents after 20.4 s and
20.2 s**, in two runs with nothing else to do. That is the limit of 500 products a second
that `fanout` has by default. The last touch could be found by a search about half a second
after it was made.

### Experiments

These runs explain the results above. Each needs a change by hand, so they are not part of
`make bench`. The raw results are in
[`benchmarks/experiments.jsonl`](benchmarks/experiments.jsonl), with three runs for each.
The throughput runs here took only 2 to 6 seconds, so the 0.2 s of delay in noticing the
end can make their numbers up to about 10% too low.

| Change | Result |
|---|---|
| `poll.interval.ms` of 50, as it is now. 200 operations/s | Commit to Kafka 36 ms (35 to 37), found by a search after 0.76 s (0.75 to 0.81), p99 1.37 s (1.37 to 1.46) |
| Debezium's default of 500, in turns with the line above | Commit to Kafka 461 ms (445 to 472), found by a search after 1.25 s (1.21 to 1.26), p99 2.11 s (2.08 to 2.18) |
| `"index": false` for `description` in `internal/transform/index.json`. One indexer | 8,017 events/s (6,894 to 8,515) |
| The same, two indexers | 11,706 events/s (11,384 to 13,367) |
| The same, four indexers | 11,927 events/s (11,400 to 13,995) |

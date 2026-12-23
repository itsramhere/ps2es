//go:build bench

// The benchmarks. They measure real indexer processes against the stack from
// "make up", one run at a time, and check in every run that the index is right:
// a fast wrong run must not count.

package test

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"elastic-proj/internal/bench"
	"elastic-proj/internal/cdc"
	"elastic-proj/internal/products"
	"elastic-proj/internal/transform"
)

var (
	quick   = flag.Bool("quick", false, "fewer points, shorter runs and no repeats: shows that the benchmark works, not how fast the indexer is")
	repeats = flag.Int("repeats", 3, "runs of each point")
	outFile = flag.String("out", "../bench-results.jsonl", "file for the raw results, one JSON object for each run")
)

// point is one configuration of the pipeline.
type point struct {
	Name         string `json:"point"`
	BatchRecords int    `json:"batch_records"`
	BatchBytes   int    `json:"batch_bytes"`
	Partitions   int32  `json:"partitions"`
	Indexers     int    `json:"indexers"`
	Vocabulary   int    `json:"vocabulary"` // different words in the descriptions, 0 if nearly all differ
}

func (p point) flags() []string {
	return []string{"-batch-records", strconv.Itoa(p.BatchRecords), "-batch-bytes", strconv.Itoa(p.BatchBytes)}
}

// baseline has the indexer's defaults and the topic's real partition count.
var baseline = point{"baseline", 1000, 5 << 20, 6, 1, 0}

// throughputPoints change one factor of the baseline each, except for two groups:
// "both" looks at partitions and indexers together, and "text" repeats two points with
// descriptions that are easier to index.
var throughputPoints = []point{
	baseline,
	{"batch", 10, 5 << 20, 6, 1, 0},
	{"batch", 100, 5 << 20, 6, 1, 0},
	{"batch", 5000, 5 << 20, 6, 1, 0},
	{"batch", 1000, 1 << 20, 6, 1, 0},
	{"partitions", 1000, 5 << 20, 1, 1, 0},
	{"partitions", 1000, 5 << 20, 12, 1, 0},
	{"indexers", 1000, 5 << 20, 6, 2, 0},
	{"indexers", 1000, 5 << 20, 6, 4, 0},
	{"both", 1000, 5 << 20, 1, 2, 0},
	{"both", 1000, 5 << 20, 2, 4, 0},
	{"both", 1000, 5 << 20, 4, 4, 0},
	{"both", 1000, 5 << 20, 12, 4, 0},
	{"text", 1000, 5 << 20, 6, 1, 10_000},
	{"text", 1000, 5 << 20, 6, 4, 10_000},
}

// drain is the result of one throughput run.
type drain struct {
	Kind  string `json:"kind"`
	Round int    `json:"round"` // 0 is the warm-up, which no table contains
	Order int    `json:"order"`
	point
	Events int `json:"events"`

	// The timed part: from the moment when every indexer had joined and all
	// partitions were assigned, to the commit of the last offset.
	TimedEvents int64   `json:"timed_events"`
	Seconds     float64 `json:"seconds"`
	Rate        float64 `json:"events_per_second"`

	EventsPerBatch float64 `json:"events_per_batch"`
	BytesPerBatch  float64 `json:"bytes_per_batch"` // of documents; -batch-bytes splits it
	Redelivered    int     `json:"redelivered"`     // after partitions had moved
	Documents      int     `json:"documents"`
	cpuUse
	Index indexWork `json:"elasticsearch_thread_seconds"`
}

func TestThroughput(t *testing.T) {
	points, rounds, events := throughputPoints, *repeats, 40_000
	if *quick {
		points, rounds, events = []point{baseline, throughputPoints[2], throughputPoints[7]}, 1, 8_000
	}
	partitions := map[int][]int32{} // that need a topic, by vocabulary
	for _, p := range points {
		if !slices.Contains(partitions[p.Vocabulary], p.Partitions) {
			partitions[p.Vocabulary] = append(partitions[p.Vocabulary], p.Partitions)
		}
	}
	sources := map[int]filled{}
	for _, vocabulary := range slices.Sorted(maps.Keys(partitions)) {
		sources[vocabulary] = fillTopics(t, partitions[vocabulary], events, vocabulary)
	}

	var results []drain
	run := func(round, order int, p point) {
		name := fmt.Sprintf("round %d/%s: records=%d MiB=%d partitions=%d indexers=%d vocabulary=%d", round, p.Name, p.BatchRecords, p.BatchBytes>>20, p.Partitions, p.Indexers, p.Vocabulary)
		t.Run(name, func(t *testing.T) {
			r := measureDrain(t, p, sources[p.Vocabulary])
			r.Round, r.Order = round, order
			save(t, r)
			if round > 0 {
				results = append(results, r)
			}
			t.Logf("%.0f events/s, %d events in %.1f s, %.0f per batch", r.Rate, r.TimedEvents, r.Seconds, r.EventsPerBatch)
		})
	}
	run(0, 0, baseline)
	for round := 1; round <= rounds; round++ {
		// A new order each time, so that no point always comes early or late.
		for order, i := range rand.New(rand.NewPCG(1, uint64(round))).Perm(len(points)) {
			run(round, order, points[i])
		}
	}
	printThroughput(points, results)
}

// filled is a fixed set of events, the same in a topic for each partition count.
type filled struct {
	topics map[int32]string
	events int
	bytes  float64                  // the size of an average document
	want   map[int64]bench.Document // what an index of these events must hold
}

// fillTopics lets the load generator change the products table and copies the
// events that Debezium makes of it. Key, value and order within a row stay as they
// were, and the key decides the partition as it does for Debezium.
func fillTopics(t *testing.T, partitions []int32, events, vocabulary int) filled {
	t.Helper()
	f := filled{topics: map[int32]string{}, events: events, want: map[int64]bench.Document{}}
	for _, n := range partitions {
		f.topics[n] = newTopic(t, n, nil)
	}
	removeNewProducts(t)
	begin := topicEnds(t)
	generator := launch(t, loadgenBinary, "-rate", "0", "-duration", "10m", "-workers", "8", "-vocabulary", strconv.Itoa(vocabulary))
	within(t, 10*time.Minute, "enough events", func() error {
		if made := sum(topicEnds(t)) - sum(begin); made < int64(events) {
			return fmt.Errorf("%d of %d", made, events)
		}
		return nil
	})
	generator.interrupt()

	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers...),
		// As the producer of Kafka Connect does it.
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.ProducerBatchCompression(kgo.NoCompression()),
		kgo.ProducerBatchMaxBytes(16<<10))
	must(t, err)
	defer producer.Close()
	consumer := consumeFrom(t, begin)
	defer consumer.Close()
	bytes, documents := 0, 0
	for left := events; left > 0; {
		fetches := consumer.PollRecords(t.Context(), left)
		must(t, fetches.Err())
		var copies []*kgo.Record
		var changes []cdc.Change
		for _, r := range fetches.Records() {
			c, ok, err := cdc.Parse(r.Key, r.Value)
			if err != nil || !ok {
				t.Fatalf("unusable event at partition %d offset %d: %v", r.Partition, r.Offset, err)
			}
			if c.Version > f.want[c.ID].Version {
				f.want[c.ID] = bench.Document{Version: c.Version, Deleted: c.Row == nil}
			}
			for _, topic := range f.topics {
				copies = append(copies, &kgo.Record{Topic: topic, Key: r.Key, Value: r.Value})
			}
			bytes += len(r.Value)
			changes = append(changes, c)
			left--
		}
		documents += documentsSize(t, changes)
		must(t, producer.ProduceSync(t.Context(), copies...).FirstErr())
	}
	f.bytes = float64(documents) / float64(events)
	t.Logf("%d events of %d products; on average %d bytes in Kafka and %.0f in Elasticsearch", events, len(f.want), bytes/events, f.bytes)
	return f
}

// documentsSize returns the total length of the documents that the changes give.
func documentsSize(t *testing.T, changes []cdc.Change) int {
	t.Helper()
	var rows []cdc.Row
	for _, c := range changes {
		if c.Row != nil {
			rows = append(rows, *c.Row)
		}
	}
	details, err := products.Lookup(t.Context(), db, rows)
	must(t, err)
	size := 0
	for _, c := range changes {
		if c.Row == nil {
			size += len(transform.Deleted(c.ID))
			continue
		}
		document, err := details.Document(*c.Row)
		must(t, err)
		size += len(document)
	}
	return size
}

func measureDrain(t *testing.T, p point, source filled) drain {
	t.Cleanup(func() { time.Sleep(3 * time.Second) }) // the last cleanup: Elasticsearch rests after the index has gone
	tg := newTarget(t, source.topics[p.Partitions])
	var indexers []*process
	for range p.Indexers {
		indexers = append(indexers, start(t, tg, append(p.flags(), "-metrics", "127.0.0.1:0")...))
	}
	waitAssigned(t, tg, p)
	before, left, err := lag(tg)
	started := time.Now()
	must(t, err)
	if left == 0 {
		t.Fatal("everything was indexed before the timed part began: too few events")
	}
	cpu := measureCPU(t)
	within(t, 20*time.Minute, "drain", func() error {
		for range 4 { // more often than within asks
			_, left, err := lag(tg)
			if err != nil || left == 0 {
				return err
			}
			time.Sleep(50 * time.Millisecond)
		}
		return fmt.Errorf("%d events left", left)
	})
	seconds := time.Since(started).Seconds()
	r := drain{
		Kind: "throughput", point: p, Events: source.events, TimedEvents: int64(source.events) - before, Seconds: seconds,
		cpuUse: cpu.stop(t),
	}
	r.Rate = float64(r.TimedEvents) / seconds

	batches, events := 0.0, 0
	for _, x := range indexers {
		m := scrape(t, metricsAddress(t, x))
		batches += m["indexer_batch_duration_seconds_count"]
		if m["indexer_elasticsearch_retries_total"] > 0 {
			t.Fatalf("Elasticsearch refused %v requests", m["indexer_elasticsearch_retries_total"])
		}
		counts := x.stop()
		events += counts["events"]
		if counts["dead-lettered"] > 0 {
			t.Fatalf("%d dead letters", counts["dead-lettered"])
		}
		// Of the whole life of the process, the part that belongs to the timed events.
		r.IndexerCores += (x.cmd.ProcessState.UserTime() + x.cmd.ProcessState.SystemTime()).Seconds() / seconds
	}
	r.IndexerCores *= float64(r.TimedEvents) / float64(events)
	r.EventsPerBatch = float64(events) / batches
	r.BytesPerBatch = r.EventsPerBatch * source.bytes
	r.Redelivered = events - source.events
	r.Index = workOf(t, tg.index)

	got := versions(t, tg.index)
	if err := bench.Compare(source.want, got); err != nil {
		t.Fatalf("this run does not count: %v", err)
	}
	r.Documents = len(got)
	return r
}

// waitAssigned waits until all indexers are in the group, share all partitions, and
// none that could have one is without.
func waitAssigned(t *testing.T, tg target, p point) {
	t.Helper()
	deadline := time.Now().Add(patience)
	for {
		groups, err := admin.DescribeGroups(t.Context(), tg.group)
		must(t, err)
		g := groups[tg.group]
		assigned, busy := 0, 0
		for _, m := range g.Members {
			if a, ok := m.Assigned.AsConsumer(); ok {
				mine := 0
				for _, topic := range a.Topics {
					mine += len(topic.Partitions)
				}
				assigned += mine
				if mine > 0 {
					busy++
				}
			}
		}
		if g.State == "Stable" && len(g.Members) == p.Indexers && assigned == int(p.Partitions) && busy == min(p.Indexers, int(p.Partitions)) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("group %s: %s, %d members, %d partitions assigned", tg.group, g.State, len(g.Members), assigned)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// versions reads the state of every document, tombstones included.
func versions(t *testing.T, index string) map[int64]bench.Document {
	t.Helper()
	if status, body := request(t, http.MethodPost, "/"+index+"/_refresh", ""); status != http.StatusOK {
		t.Fatalf("refresh %s: %d %s", index, status, body)
	}
	found := map[int64]bench.Document{}
	const size = 10_000
	after := ""
	for {
		status, body := request(t, http.MethodPost, "/"+index+"/_search?filter_path=hits.hits",
			fmt.Sprintf(`{"size":%d,"sort":[{"id":"asc"}],"version":true,"_source":["id","deleted"]%s}`, size, after))
		if status != http.StatusOK {
			t.Fatalf("search %s: %d %s", index, status, body)
		}
		var page struct {
			Hits struct {
				Hits []struct {
					Version int64 `json:"_version"`
					Source  struct {
						ID      int64
						Deleted bool
					} `json:"_source"`
				}
			}
		}
		must(t, json.Unmarshal(body, &page))
		for _, h := range page.Hits.Hits {
			found[h.Source.ID] = bench.Document{Version: h.Version, Deleted: h.Source.Deleted}
			after = fmt.Sprintf(`,"search_after":[%d]`, h.Source.ID)
		}
		if len(page.Hits.Hits) < size {
			return found
		}
	}
}

// indexWork is how long the threads of Elasticsearch worked on one index, in seconds.
type indexWork struct {
	Index     float64 `json:"index"`
	Refresh   float64 `json:"refresh"`
	Refreshes int     `json:"refreshes"`
	Merge     float64 `json:"merge"`
}

func workOf(t *testing.T, index string) indexWork {
	t.Helper()
	_, body := request(t, http.MethodGet, "/"+index+"/_stats/indexing,refresh,merge?filter_path=_all.primaries", "")
	var stats struct {
		All struct {
			Primaries struct {
				Indexing struct {
					Millis float64 `json:"index_time_in_millis"`
				}
				Refresh struct {
					Total  int
					Millis float64 `json:"total_time_in_millis"`
				}
				Merges struct {
					Millis float64 `json:"total_time_in_millis"`
				}
			}
		} `json:"_all"`
	}
	must(t, json.Unmarshal(body, &stats))
	p := stats.All.Primaries
	return indexWork{p.Indexing.Millis / 1000, p.Refresh.Millis / 1000, p.Refresh.Total, p.Merges.Millis / 1000}
}

// cpuUse is given in cores: 1.5 is one and a half of the machine's. Busy, Waiting
// and Stolen are shares of all cores.
type cpuUse struct {
	IndexerCores  float64 `json:"cpu_indexers"`
	Elasticsearch float64 `json:"cpu_elasticsearch"`
	Kafka         float64 `json:"cpu_kafka"`
	Connect       float64 `json:"cpu_connect"`
	Postgres      float64 `json:"cpu_postgres"`
	Benchmark     float64 `json:"cpu_benchmark"`
	Busy          float64 `json:"machine_busy"`
	Waiting       float64 `json:"machine_io_wait"`
	Stolen        float64 `json:"machine_stolen"` // by the hypervisor, for others
}

type cpuReading struct {
	at         time.Time
	containers map[string]float64 // seconds
	benchmark  float64
	machine    []float64 // the first line of /proc/stat
	err        error
}

type cpuMeter struct{ before chan cpuReading }

// measureCPU starts in the background, because asking the containers takes a while.
func measureCPU(t *testing.T) cpuMeter {
	m := cpuMeter{make(chan cpuReading, 1)}
	go func() { m.before <- readCPU(t.Context()) }()
	return m
}

func (m cpuMeter) stop(t *testing.T) cpuUse {
	t.Helper()
	before, after := <-m.before, readCPU(t.Context())
	must(t, before.err)
	must(t, after.err)
	seconds := after.at.Sub(before.at).Seconds()
	cores := func(service string) float64 {
		return (after.containers[service] - before.containers[service]) / seconds
	}
	total, ticks := 0.0, make([]float64, 8)
	for i := range ticks {
		ticks[i] = after.machine[i] - before.machine[i]
		total += ticks[i]
	}
	const idle, waiting, stolen = 3, 4, 7
	return cpuUse{
		Elasticsearch: cores("elasticsearch"), Kafka: cores("kafka"), Connect: cores("connect"), Postgres: cores("postgres"),
		Benchmark: (after.benchmark - before.benchmark) / seconds,
		Busy:      1 - (ticks[idle]+ticks[waiting])/total,
		Waiting:   ticks[waiting] / total,
		Stolen:    ticks[stolen] / total,
	}
}

func readCPU(ctx context.Context) cpuReading {
	r := cpuReading{containers: map[string]float64{}}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, service := range []string{"postgres", "kafka", "connect", "elasticsearch"} {
		wg.Go(func() {
			// The kernel's own count of the container's CPU time, for version 1 or 2 of
			// control groups, and then that of the whole machine.
			out, err := exec.CommandContext(ctx, "docker", "compose", "-f", "../deploy/docker-compose.yml", "exec", "-T", service, "sh", "-c",
				`cat /sys/fs/cgroup/cpuacct/cpuacct.usage 2>/dev/null || sed -n 's/^usage_usec \(.*\)/\1000/p' /sys/fs/cgroup/cpu.stat; sed 1q /proc/stat`).Output()
			mu.Lock()
			defer mu.Unlock()
			usage, machine, _ := strings.Cut(string(out), "\n")
			nanoseconds, parseErr := strconv.ParseFloat(usage, 64)
			fields := strings.Fields(machine)
			if err != nil || parseErr != nil || len(fields) < 9 {
				r.err = fmt.Errorf("CPU use of %s: %v %q", service, err, out)
				return
			}
			r.containers[service] = nanoseconds / 1e9
			r.machine = nil
			for _, f := range fields[1:9] {
				ticks, _ := strconv.ParseFloat(f, 64)
				r.machine = append(r.machine, ticks)
			}
		})
	}
	wg.Wait()
	r.at = time.Now()
	var self syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &self); err != nil {
		r.err = err
	}
	r.benchmark = time.Duration(self.Utime.Nano() + self.Stime.Nano()).Seconds()
	return r
}

// removeNewProducts deletes the rows that are added from now on, at the end of the
// test, and waits until Debezium has sent those deletes.
func removeNewProducts(t *testing.T) {
	t.Helper()
	var last int64
	must(t, db.QueryRow(t.Context(), `SELECT COALESCE(pg_sequence_last_value(pg_get_serial_sequence('products', 'id')), 0)`).Scan(&last))
	t.Cleanup(func() {
		ctx := context.Background()
		// Ids that tests choose themselves are far above the sequence.
		if _, err := db.Exec(ctx, `DELETE FROM products WHERE id > $1
			AND id <= pg_sequence_last_value(pg_get_serial_sequence('products', 'id'))`, last); err != nil {
			t.Error(err)
		}
		if _, err := db.Exec(ctx, `VACUUM products`); err != nil {
			t.Error(err)
		}
		for end, before := int64(0), int64(-1); end != before; time.Sleep(3 * time.Second) {
			before, end = end, sum(topicEnds(t))
		}
	})
}

// topicEnds returns the end of each partition of the real change topic.
func topicEnds(t *testing.T) map[int32]int64 {
	t.Helper()
	ends, err := admin.ListEndOffsets(context.Background(), topic)
	must(t, err)
	must(t, ends.Error())
	offsets := map[int32]int64{}
	for partition, o := range ends[topic] {
		offsets[partition] = o.Offset
	}
	return offsets
}

func sum(offsets map[int32]int64) int64 {
	total := int64(0)
	for _, o := range offsets {
		total += o
	}
	return total
}

// consumeFrom reads the real change topic without a group.
func consumeFrom(t *testing.T, offsets map[int32]int64) *kgo.Client {
	t.Helper()
	from := map[int32]kgo.Offset{}
	for partition, o := range offsets {
		from[partition] = kgo.NewOffset().At(o)
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: from}))
	must(t, err)
	return client
}

// interrupt ends a load generator early, as Ctrl-C does.
func (p *process) interrupt() {
	p.t.Helper()
	must(p.t, p.cmd.Process.Signal(syscall.SIGTERM))
	if out, err := p.wait(); err != nil {
		p.t.Fatalf("%s: %v\n%s", p.name, err, out)
	}
}

var openResults sync.Once

// save appends one result to the file at once, so that a run that fails later
// loses nothing. The first result of a benchmark replaces the old file.
func save(t *testing.T, result any) {
	t.Helper()
	mode := os.O_APPEND
	openResults.Do(func() { mode = os.O_TRUNC })
	file, err := os.OpenFile(*outFile, os.O_CREATE|os.O_WRONLY|mode, 0o644)
	must(t, err)
	defer file.Close()
	if mode == os.O_TRUNC {
		must(t, json.NewEncoder(file).Encode(machine(t)))
	}
	must(t, json.NewEncoder(file).Encode(result))
}

func machine(t *testing.T) any {
	t.Helper()
	out, err := exec.Command("docker", "info", "--format", `{"cores":{{.NCPU}},"memory_bytes":{{.MemTotal}}}`).Output()
	must(t, err)
	info := map[string]any{}
	must(t, json.NewDecoder(bytes.NewReader(out)).Decode(&info))
	info["kind"], info["started"], info["quick"] = "machine", time.Now().UTC().Format(time.RFC3339), *quick
	return info
}

func printThroughput(points []point, results []drain) {
	fmt.Print("\n| Batch limit | Partitions | Indexers | Vocabulary | Events/s, median (range) | Runs | Events per batch | MiB per batch | Cores: indexers | Elasticsearch | Kafka | Machine busy |\n",
		"|---|---|---|---|---|---|---|---|---|---|---|---|\n")
	for _, p := range points {
		var of []drain
		for _, r := range results {
			if r.point == p {
				of = append(of, r)
			}
		}
		if len(of) == 0 {
			continue // all its runs failed, and said so
		}
		fmt.Printf("| %d, %d MiB | %d | %d | %d | %s | %d | %.0f | %.1f | %.1f | %.1f | %.1f | %.0f%% |\n",
			p.BatchRecords, p.BatchBytes>>20, p.Partitions, p.Indexers, p.Vocabulary,
			spread(of, "%.0f", func(r drain) float64 { return r.Rate }), len(of),
			middle(of, func(r drain) float64 { return r.EventsPerBatch }),
			middle(of, func(r drain) float64 { return r.BytesPerBatch / (1 << 20) }),
			middle(of, func(r drain) float64 { return r.IndexerCores }),
			middle(of, func(r drain) float64 { return r.Elasticsearch }),
			middle(of, func(r drain) float64 { return r.Kafka }),
			100*middle(of, func(r drain) float64 { return r.Busy }))
	}
	fmt.Println()
}

func middle[T any](runs []T, value func(T) float64) float64 {
	values := make([]float64, len(runs))
	for i, r := range runs {
		values[i] = value(r)
	}
	median, _, _ := bench.Spread(values)
	return median
}

// spread formats the median and the range of the runs.
func spread[T any](runs []T, format string, value func(T) float64) string {
	values := make([]float64, len(runs))
	for i, r := range runs {
		values[i] = value(r)
	}
	median, low, high := bench.Spread(values)
	return fmt.Sprintf(format+" ("+format+" to "+format+")", median, low, high)
}

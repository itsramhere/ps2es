//go:build bench

package test

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"elastic-proj/internal/bench"
	"elastic-proj/internal/cdc"
)

var rates = flag.String("rates", "50,200,400,600,800", "load in operations a second for the delay benchmark")

const (
	warmUp       = 10 * time.Second // changes of this time are not measured
	pollInterval = 20 * time.Millisecond
)

// delayPoint is one load. An empty Refresh leaves the index as the indexer makes it.
type delayPoint struct {
	TargetRate int    `json:"target_operations_per_second"`
	Refresh    string `json:"index_refresh_interval"`
}

// quantiles are in milliseconds.
type quantiles struct {
	P50 int64 `json:"p50_ms"`
	P90 int64 `json:"p90_ms"`
	P99 int64 `json:"p99_ms"`
	Max int64 `json:"max_ms"`
}

type delayRun struct {
	Kind  string `json:"kind"`
	Round int    `json:"round"` // 0 is the warm-up, which no table contains
	Order int    `json:"order"`
	delayPoint
	Rate    float64 `json:"operations_per_second"` // what the load generator reached
	Changes int     `json:"changes_measured"`
	PerSec  float64 `json:"changes_per_second"`

	// From the commit in Postgres until the change was in Kafka, stored in
	// Elasticsearch, and found by a search. The first two leave out the changes that a
	// newer one replaced before a search could show them.
	Sent       quantiles `json:"commit_to_kafka"`
	Indexed    quantiles `json:"commit_to_indexed"`
	Searchable quantiles `json:"commit_to_searchable"`
	Visible    quantiles `json:"indexed_to_searchable"`
	Replaced   int       `json:"replaced_before_visible"`

	Growth int64 `json:"growth_ms"` // see bench.Growth
	Behind bool  `json:"fell_behind"`

	// How much later than the truth a search may have been noticed to show a
	// change: from the start of the search before to the answer of this one.
	SearchError     quantiles `json:"search_error"`
	CheckpointError quantiles `json:"checkpoint_error"`

	// The indexer's own mean over the whole run, warm-up included, and ours over the
	// same changes, as a check of both.
	IndexerMean float64 `json:"indexer_mean_commit_to_indexed_ms"`
	OurMean     float64 `json:"our_mean_commit_to_indexed_ms"`

	cpuUse
	Index indexWork `json:"elasticsearch_thread_seconds"` // warm-up included
}

func TestDelay(t *testing.T) {
	var points []delayPoint
	for _, r := range strings.Split(*rates, ",") {
		rate, err := strconv.Atoi(r)
		must(t, err)
		points = append(points, delayPoint{TargetRate: rate})
	}
	// Not the default: it shows what the refresh interval costs in delay.
	points = append(points, delayPoint{points[min(1, len(points)-1)].TargetRate, "200ms"})
	rounds, length := *repeats, time.Minute
	if *quick {
		points, rounds, length = []delayPoint{{TargetRate: 100}}, 1, 15*time.Second
	}
	var results []delayRun
	run := func(round, order int, p delayPoint) {
		t.Run(fmt.Sprintf("round %d/rate=%d refresh=%s", round, p.TargetRate, p.Refresh), func(t *testing.T) {
			r := measureDelay(t, p, length)
			r.Round, r.Order = round, order
			save(t, r)
			if round > 0 {
				results = append(results, r)
			}
			t.Logf("%.0f operations/s, %d changes: searchable after %d ms (p50), %d ms (p99); growth %d ms", r.Rate, r.Changes, r.Searchable.P50, r.Searchable.P99, r.Growth)
		})
	}
	run(0, 0, points[len(points)-1]) // warm-up
	for round := 1; round <= rounds; round++ {
		for order, i := range rand.New(rand.NewPCG(2, uint64(round))).Perm(len(points)) {
			run(round, order, points[i])
		}
	}
	printDelay(points, results)
}

func measureDelay(t *testing.T, p delayPoint, length time.Duration) delayRun {
	removeNewProducts(t)
	tg := newTarget(t, topic)
	if out, err := launch(t, reindexerBinary, append([]string{"build"}, tg.flags()...)...).wait(); err != nil {
		t.Fatalf("build the index: %v\n%s", err, out)
	}
	if p.Refresh != "" {
		if status, body := request(t, http.MethodPut, "/"+tg.index+"/_settings", fmt.Sprintf(`{"index":{"refresh_interval":%q}}`, p.Refresh)); status != http.StatusOK {
			t.Fatalf("refresh interval: %d %s", status, body)
		}
	}
	indexer := start(t, tg, "-metrics", "127.0.0.1:0")
	waitDrained(t, tg)

	watch := startObserver(t, tg.index)
	generator := launch(t, loadgenBinary, "-rate", strconv.Itoa(p.TargetRate), "-duration", (warmUp + length).String(), "-workers", "8")
	from := time.Now().Add(warmUp)
	time.Sleep(warmUp)
	cpu := measureCPU(t)
	<-generator.done
	to := time.Now()
	use := cpu.stop(t)
	must(t, generator.err)
	made, rate := loadSummary(t, generator)

	within(t, 5*time.Minute, "all changes in Kafka", func() error {
		must(t, watch.failure())
		if seen := watch.count(); seen != made {
			return fmt.Errorf("%d of %d", seen, made)
		}
		return nil
	})
	waitDrained(t, tg)
	eventually(t, "the last write in a search", func() error {
		must(t, watch.failure())
		return watch.caughtUp(t.Context(), tg.index)
	})
	watch.stop()
	must(t, watch.failure())
	all, err := bench.Match(watch.changes, watch.sightings, watch.checkpoints)
	must(t, err)
	reconcile(t, tg).expect(t, inSync, map[string][]string{})

	r := delayRun{Kind: "delay", delayPoint: p, Rate: rate, cpuUse: use,
		SearchError: quantilesOf(watch.searchGaps), CheckpointError: quantilesOf(watch.checkpointGaps)}
	m := scrape(t, metricsAddress(t, indexer))
	r.IndexerMean = 1000 * m["indexer_commit_to_indexed_seconds_sum"] / m["indexer_commit_to_indexed_seconds_count"]
	r.Index = workOf(t, tg.index)
	indexer.stop()
	r.IndexerCores = (indexer.cmd.ProcessState.UserTime() + indexer.cmd.ProcessState.SystemTime()).Seconds() / to.Sub(from.Add(-warmUp)).Seconds()

	var measured []bench.Delays
	var sent, indexed, searchable, refresh []time.Duration
	known := 0
	for _, d := range all {
		if d.Known {
			r.OurMean += float64(d.Indexed.Milliseconds())
			known++
		}
		if d.Committed.Before(from) || d.Committed.After(to) {
			continue
		}
		measured = append(measured, d)
		searchable = append(searchable, d.Searchable)
		if d.Known {
			sent = append(sent, d.Sent)
			indexed = append(indexed, d.Indexed)
			refresh = append(refresh, d.Searchable-d.Indexed)
		} else {
			r.Replaced++
		}
	}
	r.OurMean /= float64(known)
	r.Changes, r.PerSec = len(measured), float64(len(measured))/to.Sub(from).Seconds()
	r.Sent, r.Indexed, r.Searchable, r.Visible = quantilesOf(sent), quantilesOf(indexed), quantilesOf(searchable), quantilesOf(refresh)
	growth := bench.Growth(measured)
	r.Growth, r.Behind = growth.Milliseconds(), growth > time.Second
	return r
}

func quantilesOf(waits []time.Duration) quantiles {
	slices.Sort(waits)
	at := func(p float64) int64 { return bench.Percentile(waits, p).Milliseconds() }
	return quantiles{at(50), at(90), at(99), at(100)}
}

// loadSummary returns how many events the load generator's operations make, and its
// rate.
func loadSummary(t *testing.T, generator *process) (events int, rate float64) {
	t.Helper()
	out := generator.output.String()
	for _, m := range regexp.MustCompile(`(?m)^(insert|update|delete|reinsert) +(\d+)$`).FindAllStringSubmatch(out, -1) {
		n, _ := strconv.Atoi(m[2])
		if m[1] == "reinsert" {
			n *= 2 // a delete and an insert
		}
		events += n
	}
	m := regexp.MustCompile(`\(([\d.]+) ops/s\)`).FindStringSubmatch(out)
	if events == 0 || m == nil {
		t.Fatalf("no summary in:\n%s", out)
	}
	rate, _ = strconv.ParseFloat(m[1], 64)
	return events, rate
}

// observer notes every change that Debezium sends, and polls the index for what
// searches show and for how far its writes are stored. It joins them afterwards.
type observer struct {
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu             sync.Mutex
	last           int64 // the newest write that a search has shown
	changes        []bench.Change
	sightings      []bench.Sighting
	checkpoints    []bench.Checkpoint
	searchGaps     []time.Duration
	checkpointGaps []time.Duration
	err            error
}

func startObserver(t *testing.T, index string) *observer {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	o := &observer{cancel: cancel, last: -1}
	t.Cleanup(o.stop)
	consumer := consumeFrom(t, topicEnds(t))
	// The rows that the reindexer copied are not news.
	must(t, o.look(ctx, index))
	o.sightings = nil

	o.wg.Go(func() { defer consumer.Close(); o.fail(ctx, o.follow(ctx, consumer)) })
	o.wg.Go(func() {
		o.fail(ctx, poll(ctx, &o.searchGaps, func() error { return o.look(ctx, index) }))
	})
	o.wg.Go(func() {
		o.fail(ctx, poll(ctx, &o.checkpointGaps, func() error { return o.checkpoint(ctx, index) }))
	})
	return o
}

func (o *observer) stop() {
	o.cancel()
	o.wg.Wait()
}

func (o *observer) count() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.changes)
}

// caughtUp returns an error until searches have shown the last write of the index.
func (o *observer) caughtUp(ctx context.Context, index string) error {
	if err := o.checkpoint(ctx, index); err != nil {
		return err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if stored := o.checkpoints[len(o.checkpoints)-1].SeqNo; o.last < stored {
		return fmt.Errorf("a search showed write %d of %d", o.last, stored)
	}
	return nil
}

func (o *observer) fail(ctx context.Context, err error) {
	if err == nil || ctx.Err() != nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.err = err
}

// failure returns the error that ended one of the observer's loops, if any.
func (o *observer) failure() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.err
}

func (o *observer) follow(ctx context.Context, consumer *kgo.Client) error {
	for {
		fetches := consumer.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			return err
		}
		for _, r := range fetches.Records() {
			c, ok, err := cdc.Parse(r.Key, r.Value)
			if err != nil || !ok {
				return fmt.Errorf("unusable event at partition %d offset %d: %w", r.Partition, r.Offset, err)
			}
			o.mu.Lock()
			o.changes = append(o.changes, bench.Change{ID: c.ID, Version: c.Version, Committed: c.Committed, Sent: r.Timestamp})
			o.mu.Unlock()
		}
	}
}

// poll repeats ask, and notes the time from the start of each to the end of the next.
func poll(ctx context.Context, gaps *[]time.Duration, ask func() error) error {
	for before := time.Now(); ; {
		started := time.Now()
		if err := ask(); err != nil {
			return err
		}
		*gaps = append(*gaps, time.Since(before))
		before = started
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(pollInterval):
		}
	}
}

// look asks for every document that a write after o.last left behind. One indexer
// writes one batch after another into one shard, so what a refresh shows has no gaps
// that a later one could fill. If it did have, Match would miss a change and fail.
func (o *observer) look(ctx context.Context, index string) error {
	const size = 10_000
	for {
		var page struct {
			Hits struct {
				Hits []struct {
					ID      int64 `json:"_id,string"`
					Version int64 `json:"_version"`
					SeqNo   int64 `json:"_seq_no"`
				}
			}
		}
		err := ask(ctx, http.MethodPost, "/"+index+"/_search?filter_path=hits.hits._id,hits.hits._version,hits.hits._seq_no",
			fmt.Sprintf(`{"size":%d,"query":{"range":{"_seq_no":{"gt":%d}}},"sort":[{"_seq_no":"asc"}],"version":true,"seq_no_primary_term":true,"_source":false}`, size, o.last), &page)
		if err != nil {
			return err
		}
		at := time.Now()
		o.mu.Lock()
		for _, h := range page.Hits.Hits {
			o.sightings = append(o.sightings, bench.Sighting{ID: h.ID, Version: h.Version, SeqNo: h.SeqNo, At: at})
			o.last = h.SeqNo
		}
		o.mu.Unlock()
		if len(page.Hits.Hits) < size {
			return nil
		}
	}
}

// checkpoint notes how far the writes are on disk, which is when Elasticsearch
// acknowledges them.
func (o *observer) checkpoint(ctx context.Context, index string) error {
	var stats struct {
		Indices map[string]struct {
			Shards map[string][]struct {
				SeqNo struct {
					Global int64 `json:"global_checkpoint"`
				} `json:"seq_no"`
			}
		}
	}
	if err := ask(ctx, http.MethodGet, "/"+index+"/_stats/docs?level=shards&filter_path=indices.*.shards.*.seq_no", "", &stats); err != nil {
		return err
	}
	shard := stats.Indices[index].Shards["0"]
	if len(shard) == 0 {
		return fmt.Errorf("no shard 0 in the statistics of %s", index)
	}
	seqNo := shard[0].SeqNo.Global
	o.mu.Lock()
	defer o.mu.Unlock()
	if n := len(o.checkpoints); n == 0 || o.checkpoints[n-1].SeqNo < seqNo {
		o.checkpoints = append(o.checkpoints, bench.Checkpoint{SeqNo: seqNo, At: time.Now()})
	}
	return nil
}

func ask(ctx context.Context, method, path, body string, answer any) error {
	req, err := http.NewRequestWithContext(ctx, method, elasticsearchURL+path, strings.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s %s: status %d: %s", method, path, resp.StatusCode, data)
	}
	return json.Unmarshal(data, answer)
}

func printDelay(points []delayPoint, results []delayRun) {
	fmt.Print("\n| Operations/s | Refresh | Changes measured | p50, median (range) | p99, median (range) | Commit to Kafka p50 | Commit to indexed p50 / p99 | Indexed to searchable p50 / p99 | Machine busy |\n",
		"|---|---|---|---|---|---|---|---|---|\n")
	for _, p := range points {
		var of []delayRun
		behind, changes := 0, 0
		for _, r := range results {
			if r.delayPoint == p {
				of = append(of, r)
				changes += r.Changes
				if r.Behind {
					behind++
				}
			}
		}
		if len(of) == 0 {
			continue // all its runs failed, and said so
		}
		ms := func(value func(delayRun) int64) string {
			return spread(of, "%.0f", func(r delayRun) float64 { return float64(value(r)) }) + " ms"
		}
		p50, p99 := ms(func(r delayRun) int64 { return r.Searchable.P50 }), ms(func(r delayRun) int64 { return r.Searchable.P99 })
		if behind > 0 {
			p50 = fmt.Sprintf("fell behind in %d of %d runs", behind, len(of))
			p99 = "the delay grew by " + ms(func(r delayRun) int64 { return r.Growth })
		}
		mid := func(value func(delayRun) int64) float64 {
			return middle(of, func(r delayRun) float64 { return float64(value(r)) })
		}
		refresh := p.Refresh
		if refresh == "" {
			refresh = "default"
		}
		fmt.Printf("| %d (reached %.0f) | %s | %d | %s | %s | %.0f ms | %.0f / %.0f ms | %.0f / %.0f ms | %.0f%% |\n",
			p.TargetRate, middle(of, func(r delayRun) float64 { return r.Rate }), refresh, changes, p50, p99,
			mid(func(r delayRun) int64 { return r.Sent.P50 }),
			mid(func(r delayRun) int64 { return r.Indexed.P50 }), mid(func(r delayRun) int64 { return r.Indexed.P99 }),
			mid(func(r delayRun) int64 { return r.Visible.P50 }), mid(func(r delayRun) int64 { return r.Visible.P99 }),
			100*middle(of, func(r delayRun) float64 { return r.Busy }))
	}
	fmt.Println()
}

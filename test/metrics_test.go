//go:build integration

package test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// metricsAddress waits until the indexer has said where its metrics are.
func metricsAddress(t *testing.T, p *process) string {
	t.Helper()
	var address string
	eventually(t, "metrics address", func() error {
		m := regexp.MustCompile(`metrics on (\S+)`).FindStringSubmatch(p.output.String())
		if m == nil {
			return fmt.Errorf("not in the output")
		}
		address = m[1]
		return nil
	})
	return address
}

// scrape returns the indexer's series with their labels, except the index.
func scrape(t *testing.T, address string) map[string]float64 {
	t.Helper()
	resp, err := http.Get(address)
	must(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	must(t, err)
	values := map[string]float64{}
	for line := range strings.Lines(string(body)) {
		if name, value, found := strings.Cut(strings.TrimSpace(line), "} "); found {
			name = regexp.MustCompile(`index="[^"]*",?`).ReplaceAllString(name+"}", "")
			values[strings.TrimSuffix(name, "{}")], err = strconv.ParseFloat(value, 64)
			must(t, err)
		}
	}
	return values
}

// committedAt gives a hand-made event the time of its commit.
func committedAt(r *kgo.Record, at time.Time) *kgo.Record {
	r.Value = []byte(strings.Replace(string(r.Value), `"lsn":`, fmt.Sprintf(`"ts_ms":%d,"lsn":`, at.UnixMilli()), 1))
	return r
}

func TestMetrics(t *testing.T) {
	t.Parallel()
	tg := newTarget(t, newTopic(t, 1, nil))
	p := start(t, tg, "-metrics", "127.0.0.1:0")
	address := metricsAddress(t, p)

	old := time.Now().Add(-100 * time.Second)
	live := committedAt(event(tg.topic, 1, 100, productRow(1, "one")), old)
	snapshot := committedAt(event(tg.topic, 2, 100, productRow(2, "two")), old)
	snapshot.Value = []byte(strings.Replace(string(snapshot.Value), `"op":"u"`, `"op":"r"`, 1))
	malformed := &kgo.Record{Topic: tg.topic, Key: []byte(`{"id":3}`), Value: []byte(`{oops`)}
	send(t, snapshot)
	waitDrained(t, tg)
	send(t, live)
	waitDrained(t, tg)
	send(t, committedAt(event(tg.topic, 1, 100, productRow(1, "one")), old), malformed)
	waitDrained(t, tg)

	eventually(t, "metrics", func() error {
		got := scrape(t, address)
		for name, want := range map[string]float64{
			`indexer_events_total{outcome="indexed"}`:       2,
			`indexer_events_total{outcome="superseded"}`:    1,
			`indexer_events_total{outcome="dead_lettered"}`: 1,
			// Neither the snapshot row nor the superseded event has a delay.
			`indexer_commit_to_indexed_seconds_count`:    1,
			`indexer_commit_to_searchable_seconds_count`: 1,
			`indexer_searchable_pending_seconds`:         0,
			`indexer_elasticsearch_retries_total`:        0,
		} {
			if value, found := got[name]; !found || value != want {
				return fmt.Errorf("%s is %v (found=%t), want %v", name, value, found, want)
			}
		}
		indexed, searchable := got["indexer_commit_to_indexed_seconds_sum"], got["indexer_commit_to_searchable_seconds_sum"]
		if indexed < 100 || searchable < indexed || searchable > 100+patience.Seconds() {
			t.Fatalf("indexed after %.1f s and searchable after %.1f s, want a little more than 100 s", indexed, searchable)
		}
		if got["indexer_batch_duration_seconds_count"] < 3 {
			t.Fatalf("%v batches, want at least 3", got["indexer_batch_duration_seconds_count"])
		}
		return nil
	})
	p.stop()
}

// The delay counts from the commit, not from the statement that made the change.
func TestDelayStartsAtCommit(t *testing.T) {
	t.Parallel()
	tg := newTarget(t, topic)
	c := newCatalogue(t, tg)
	p := start(t, tg)
	waitDrained(t, tg)
	p.stop()
	p = start(t, tg, "-metrics", "127.0.0.1:0")
	address := metricsAddress(t, p)

	const open = 15 * time.Second
	tx, err := db.Begin(t.Context())
	must(t, err)
	defer tx.Rollback(context.Background())
	id := c.unused()
	_, err = tx.Exec(t.Context(), `INSERT INTO products (id, sku, name, description, category, brand, price)
		VALUES ($1, $2, 'n', 'd', 'it', 'it', 1)`, id, fmt.Sprintf("IT-%d", id))
	must(t, err)
	time.Sleep(open)
	must(t, tx.Commit(t.Context()))
	c.waitIndexed(id, true)

	eventually(t, "a searchable change", func() error {
		if scrape(t, address)["indexer_commit_to_searchable_seconds_count"] == 0 {
			return fmt.Errorf("none measured")
		}
		return nil
	})
	got := scrape(t, address)
	for _, name := range []string{"indexer_commit_to_indexed_seconds", "indexer_commit_to_searchable_seconds"} {
		if late := got[name+"_count"] - got[name+`_bucket{le="10"}`]; late != 0 {
			t.Errorf("%s: %v changes took over 10 s; the transaction was open for %s", name, late, open)
		}
	}
	p.stop()
}

// An indexer in trouble must not wait for its own measurements.
func TestHangingSearchDoesNotDelayIndexing(t *testing.T) {
	t.Parallel()
	u, err := url.Parse(elasticsearchURL)
	must(t, err)
	proxy := httputil.NewSingleHostReverseProxy(u)
	es := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/_search") {
			io.Copy(io.Discard, r.Body) // the server notices a lost client only then
			<-r.Context().Done()
			return
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(es.Close)

	tg := newTarget(t, newTopic(t, 1, nil))
	p := start(t, tg, "-elasticsearch", es.URL, "-metrics", "127.0.0.1:0")
	address := metricsAddress(t, p)
	const batches = 15
	started := time.Now()
	for i := range int64(batches) {
		send(t, committedAt(event(tg.topic, i, 100+i, productRow(i, "x")), time.Now()))
		waitDrained(t, tg)
		time.Sleep(200 * time.Millisecond) // long enough in all for several samples
	}
	// Each search hangs for 5 seconds before the sampler repeats it.
	if took := time.Since(started); took > 20*time.Second {
		t.Errorf("%d batches took %s", batches, took)
	}
	got := scrape(t, address)
	if got["indexer_commit_to_indexed_seconds_count"] != batches || got["indexer_commit_to_searchable_seconds_count"] != 0 ||
		got["indexer_searchable_pending_seconds"] < 2 {
		t.Errorf("got %v, want %d changes indexed, none searchable, and the wait pending", got, batches)
	}
	started = time.Now()
	p.stop()
	if took := time.Since(started); took > 3*time.Second {
		t.Errorf("the shutdown took %s", took)
	}
}

func TestMetricsPortRange(t *testing.T) {
	t.Parallel()
	// Two free neighbouring ports.
	var ports string
	for ports == "" {
		a, err := net.Listen("tcp", "127.0.0.1:0")
		must(t, err)
		first := a.Addr().(*net.TCPAddr).Port
		if b, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", first+1)); err == nil {
			ports = fmt.Sprintf("127.0.0.1:%d-%d", first, first+1)
			b.Close()
		}
		a.Close()
	}
	tg := newTarget(t, newTopic(t, 1, nil))
	first, second := start(t, tg, "-metrics", ports), start(t, tg, "-metrics", ports)
	if a, b := metricsAddress(t, first), metricsAddress(t, second); a == b {
		t.Errorf("both serve on %s", a)
	}
	// Without a port, or with metrics off, the work goes on.
	third, fourth := start(t, tg, "-metrics", ports), start(t, tg, "-metrics", "")
	eventually(t, "four indexers", func() error {
		groups, err := admin.DescribeGroups(t.Context(), tg.group)
		if err == nil && len(groups[tg.group].Members) != 4 {
			err = fmt.Errorf("%d members", len(groups[tg.group].Members))
		}
		return err
	})
	first.stop()
	second.stop()
	send(t, event(tg.topic, 1, 100, productRow(1, "one")))
	waitDrained(t, tg)
	third.stop()
	fourth.stop()
	if out := third.output.String(); !strings.Contains(out, "no metrics") {
		t.Errorf("no word about the missing port in:\n%s", out)
	}
	if out := fourth.output.String(); strings.Contains(out, "metrics") {
		t.Errorf("metrics are off, but the output mentions them:\n%s", out)
	}
}

// TestQuietTableReleasesLog must not run beside anything that writes to products:
// a change to that table would move the slot too.
func TestQuietTableReleasesLog(t *testing.T) {
	table := uniqueName("busy")
	_, err := db.Exec(t.Context(), `CREATE TABLE `+table+` (x text)`)
	must(t, err)
	t.Cleanup(func() {
		if _, err := db.Exec(context.Background(), `DROP TABLE `+table); err != nil {
			t.Error(err)
		}
	})
	position := func(sql string) int64 {
		t.Helper()
		var at int64
		must(t, db.QueryRow(t.Context(), sql).Scan(&at))
		return at
	}
	const kept = `SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint FROM pg_replication_slots WHERE slot_name = 'debezium_products'`

	// Changes that earlier tests made may still be arriving.
	eventsBefore := int64(-1)
	eventually(t, "a quiet change topic", func() error {
		last := eventsBefore
		if eventsBefore = topicTotal(t); eventsBefore != last {
			time.Sleep(3 * time.Second)
			return fmt.Errorf("%d events, %d just before", eventsBefore, last)
		}
		return nil
	})
	from := position(`SELECT (pg_current_wal_lsn() - '0/0')::bigint`)
	var most int64
	for end := time.Now().Add(40 * time.Second); time.Now().Before(end); time.Sleep(500 * time.Millisecond) {
		_, err := db.Exec(t.Context(), `INSERT INTO `+table+` SELECT repeat(md5(i::text), 30) FROM generate_series(1, 1000) i`)
		must(t, err)
		most = max(most, position(kept))
	}
	written := position(`SELECT (pg_current_wal_lsn() - '0/0')::bigint`) - from
	t.Logf("wrote %d MB of log to another table, the slot held at most %d MB", written>>20, most>>20)
	eventually(t, "release of the log written so far", func() error {
		released := position(`SELECT (restart_lsn - '0/0')::bigint FROM pg_replication_slots WHERE slot_name = 'debezium_products'`)
		if released < from+written {
			return fmt.Errorf("the slot still holds %d MB of it", (from+written-released)>>20)
		}
		return nil
	})
	// This also shows that nothing but the heartbeat can have moved the slot.
	if events := topicTotal(t); events != eventsBefore {
		t.Errorf("the change topic got %d events while the table was quiet", events-eventsBefore)
	}
}

func topicTotal(t *testing.T) int64 {
	t.Helper()
	total := int64(0)
	for _, end := range topicEnd(t)[topic] {
		total += end.Offset
	}
	return total
}

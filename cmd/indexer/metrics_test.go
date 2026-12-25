package main

import (
	"context"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"elastic-proj/internal/esbulk"
)

func TestListenMetricsTakesFirstFreePort(t *testing.T) {
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	busy := taken.Addr().String()

	free := listenMetrics([]string{busy, busy, "127.0.0.1:0"})
	if free == nil {
		t.Fatal("no listener although the last address was free")
	}
	free.Close()
	if l := listenMetrics([]string{busy}); l != nil {
		t.Errorf("listens on %s, want nothing: every address was taken", l.Addr())
	}
	if l := listenMetrics(nil); l != nil {
		t.Errorf("listens on %s, want nothing: metrics are off", l.Addr())
	}
}

func TestServeMetrics(t *testing.T) {
	es := esbulk.New(esbulk.Cluster{Nodes: []string{"http://127.0.0.1:1"}}, 1000)
	m := newMetrics("products_v2", es, newSampler(nodesAt("http://127.0.0.1:1"), "products_v2"), newNodeCounter(nodesAt("http://a:1,http://b:2,http://c:3")))
	m.superseded.Add(3)
	listener := listenMetrics([]string{"127.0.0.1:0"})
	if listener == nil {
		t.Fatal("no listener")
	}
	defer listener.Close()
	go m.serve(listener)
	resp, err := http.Get("http://" + listener.Addr().String() + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`indexer_events_total{index="products_v2",outcome="superseded"} 3`,
		// Present from the start, so that Prometheus sees the first one as a rise.
		`indexer_events_total{index="products_v2",outcome="dead_lettered"} 0`,
		`indexer_elasticsearch_retries_total{index="products_v2"} 0`,
		`indexer_searchable_pending_seconds{index="products_v2"} 0`,
		`indexer_elasticsearch_nodes_configured{index="products_v2"} 3`,
		// Not 0, which would look like a lost cluster before the first look.
		`indexer_elasticsearch_nodes{index="products_v2"} NaN`,
	} {
		if !strings.Contains(string(body), want+"\n") {
			t.Errorf("no line %s in:\n%s", want, body)
		}
	}
}

// searches is a fake Elasticsearch that finds the versions given one by one,
// and then the last one for ever. 0 is no hit, -1 an error.
func searches(t *testing.T, versions ...int) (url string, count *atomic.Int64) {
	count = &atomic.Int64{}
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch v := versions[min(int(count.Add(1)), len(versions))-1]; v {
		case -1:
			w.WriteHeader(http.StatusServiceUnavailable)
		case 0:
			io.WriteString(w, `{}`)
		default:
			fmt.Fprintf(w, `{"hits":{"hits":[{"_version":%d}]}}`, v)
		}
	}))
	t.Cleanup(s.Close)
	return s.URL, count
}

// observed returns how many delays the sampler has measured, and their sum.
func observed(t *testing.T, s *sampler) (count uint64, sum float64) {
	t.Helper()
	var m dto.Metric
	if err := s.delay.Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.Histogram.GetSampleCount(), m.Histogram.GetSampleSum()
}

func TestSamplerWaitsForTheVersion(t *testing.T) {
	for _, tt := range []struct {
		name     string
		versions []int
		searches int64
	}{
		{"absent, older, then this version", []int{0, 6, 7}, 3},
		{"a newer version", []int{8}, 1},
		{"an error is not a hit", []int{-1, 7}, 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			url, searched := searches(t, tt.versions...)
			s := newSampler(nodesAt(url), "products")
			s.follow(t.Context(), sample{"1", 7, time.Now().Add(-time.Minute)})
			if n := searched.Load(); n != tt.searches {
				t.Errorf("%d searches, want %d", n, tt.searches)
			}
			if count, sum := observed(t, s); count != 1 || sum < 60 || sum > 70 {
				t.Errorf("%d delays of %.1f s in total, want one of about 60 s, the time since the commit", count, sum)
			}
		})
	}
}

func TestSamplerIsLimited(t *testing.T) {
	t.Parallel()
	url, _ := searches(t, 7)
	s := newSampler(nodesAt(url), "products")
	go s.run(t.Context())
	for end := time.Now().Add(2500 * time.Millisecond); time.Now().Before(end); time.Sleep(time.Millisecond) {
		s.offer(sample{"1", 7, time.Now()})
	}
	if count, _ := observed(t, s); count < 2 || count > 3 {
		t.Errorf("%d samples in 2.5 s, want one a second", count)
	}
}

// Whatever happens to a search, whoever offers changes goes on at once.
func TestSamplerNeverBlocks(t *testing.T) {
	t.Parallel()
	hang := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body) // the server notices a lost client only then
		<-r.Context().Done()
	}))
	defer hang.Close()
	s := newSampler(nodesAt(hang.URL), "products")
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		s.run(ctx)
	}()

	started := time.Now()
	for s.pending() == 0 {
		s.offer(sample{"1", 7, started})
		time.Sleep(time.Millisecond)
	}
	time.Sleep(sampleInterval)
	s.offer(sample{"2", 8, started})
	if took := time.Since(started); took > 2*sampleInterval {
		t.Errorf("offers took %s while a search hung", took)
	}
	if count, _ := observed(t, s); count != 0 || s.pending() < 1 {
		t.Errorf("%d delays observed and %.1f s pending, want the wait to show as pending only", count, s.pending())
	}
	cancel()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Error("a hanging search held up the shutdown")
	}
}

func TestMeasuringLeavesFailedNode(t *testing.T) {
	t.Parallel()
	bad, asked := searches(t, -1)
	good, _ := searches(t, 7)
	s := newSampler(nodesAt(bad+","+good), "products")
	for range 2 {
		s.follow(t.Context(), sample{"1", 7, time.Now()})
	}
	if count, _ := observed(t, s); count != 2 || asked.Load() != 1 {
		t.Errorf("%d delays, and %d searches on the node that fails, want 2 and 1", count, asked.Load())
	}
}

// It answers without an error, but never has news.
func TestMeasuringLeavesOutdatedNode(t *testing.T) {
	t.Parallel()
	outdated, _ := searches(t, 6)
	good, _ := searches(t, 7)
	s := newSampler(nodesAt(outdated+","+good), "products")
	ctx, cancel := context.WithTimeout(t.Context(), 3*nodePatience)
	defer cancel()
	s.follow(ctx, sample{"1", 7, time.Now()})
	if count, _ := observed(t, s); count != 1 {
		t.Error("the change was not found on the other node")
	}
}

func TestNodeCounter(t *testing.T) {
	t.Parallel()
	node := func(status int, body string) string {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(status)
			io.WriteString(w, body)
		}))
		t.Cleanup(s.Close)
		return s.URL
	}
	cutOff, member := node(503, `{"error":"no master"}`), node(200, `{"status":"green","number_of_nodes":2}`)
	const gone = "http://127.0.0.1:1"
	for urls, want := range map[string]float64{
		member:                             2,
		gone + "," + cutOff + "," + member: 2,
		gone + "," + cutOff:                0, // there may be more, but nobody can say so
	} {
		n := newNodeCounter(nodesAt(urls))
		if !math.IsNaN(n.count()) {
			t.Errorf("%v before the first look", n.count())
		}
		for range 2 {
			n.look(t.Context())
			if n.count() != want {
				t.Errorf("%s: %v nodes, want %v", urls, n.count(), want)
			}
		}
	}
}

func nodesAt(urls string) esbulk.Cluster { return esbulk.Cluster{Nodes: strings.Split(urls, ",")} }

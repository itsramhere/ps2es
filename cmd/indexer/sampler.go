package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	sampleInterval = time.Second            // shortest time between two samples
	searchInterval = 100 * time.Millisecond // also how precise a sample is
	searchTimeout  = 5 * time.Second
	errorPause     = time.Second
)

// sample is one change that was just indexed.
type sample struct {
	id        string
	version   int64
	committed time.Time
}

// sampler measures how long changes take to show up in a search. It follows one
// change at a time, on its own goroutine and with its own requests, so a slow
// search costs samples and never holds up indexing.
type sampler struct {
	url     string
	http    http.Client
	delay   prometheus.Histogram
	next    chan sample
	waiting atomic.Pointer[sample]

	lastTaken time.Time // used by offer only
}

func newSampler(elasticsearch, index string) *sampler {
	return &sampler{
		url:  strings.TrimRight(elasticsearch, "/") + "/" + index + "/_search?filter_path=hits.hits._version",
		http: http.Client{Timeout: searchTimeout},
		delay: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "indexer_commit_to_searchable_seconds",
			Help:    "Time from the commit in Postgres until a search found the change, measured on about one change a second.",
			Buckets: delayBuckets,
		}),
		next: make(chan sample),
	}
}

// offer never blocks. The sampler takes the change only if it is idle and its
// last one is long enough ago.
func (s *sampler) offer(c sample) {
	if time.Since(s.lastTaken) < sampleInterval {
		return
	}
	select {
	case s.next <- c:
		s.lastTaken = time.Now()
	default:
	}
}

// run follows changes until ctx ends.
func (s *sampler) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case c := <-s.next:
			s.follow(ctx, c)
		}
	}
}

// follow does not give up before ctx ends: leaving out the slowest changes would
// make the delays look better than they are. pending shows the wait meanwhile.
func (s *sampler) follow(ctx context.Context, c sample) {
	s.waiting.Store(&c)
	defer s.waiting.Store(nil)
	for {
		found, err := s.searchable(ctx, c)
		if found {
			s.delay.Observe(delay(c.committed, time.Now()))
			return
		}
		pause := searchInterval
		if err != nil {
			pause = errorPause // the indexer's own requests report outages
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(pause):
		}
	}
}

// pending returns how long ago the change being followed was committed.
func (s *sampler) pending() float64 {
	if c := s.waiting.Load(); c != nil {
		return delay(c.committed, time.Now())
	}
	return 0
}

// searchable reports whether a search finds the change or a newer one of the
// same row. It searches the index, because the alias hides deleted products.
func (s *sampler) searchable(ctx context.Context, c sample) (bool, error) {
	query := fmt.Appendf(nil, `{"query":{"ids":{"values":[%q]}},"version":true,"_source":false}`, c.id)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(query))
	if err != nil {
		return false, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.http.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("status %d", resp.StatusCode)
	}
	var answer struct {
		Hits struct {
			Hits []struct {
				Version int64 `json:"_version"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&answer); err != nil {
		return false, err
	}
	hits := answer.Hits.Hits
	return len(hits) > 0 && hits[0].Version >= c.version, nil
}

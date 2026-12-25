package main

import (
	"errors"
	"log"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"elastic-proj/internal/esbulk"
	"elastic-proj/internal/pipeline"
)

// metrics is what the indexer reports to Prometheus. Every series carries the
// index as a label, because two indexers often fill different ones.
type metrics struct {
	registry *prometheus.Registry

	indexed, superseded, deadLettered prometheus.Counter

	batchDuration prometheus.Histogram
	indexedDelay  prometheus.Histogram
}

// delayBuckets reach from a healthy pipeline to one that catches up after hours.
var delayBuckets = []float64{
	.025, .05, .1, .2, .3, .5, .75, 1, 1.25, 1.5, 1.75, 2, 2.5, 3, 5, 10, 30, 60, 120, 300, 600, 1800, 3600, 4 * 3600,
}

func newMetrics(index string, es *esbulk.Client, s *sampler, n *nodeCounter) *metrics {
	registry := prometheus.NewRegistry()
	events := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "indexer_events_total",
		Help: "Events whose offsets were committed, by what became of them.",
	}, []string{"outcome"})
	m := &metrics{
		registry:     registry,
		indexed:      events.WithLabelValues("indexed"),
		superseded:   events.WithLabelValues("superseded"),
		deadLettered: events.WithLabelValues("dead_lettered"),
		batchDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "indexer_batch_duration_seconds",
			Help:    "Time from receiving a batch to committing its offsets, retries included.",
			Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 300, 900},
		}),
		indexedDelay: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "indexer_commit_to_indexed_seconds",
			Help:    "Time from the commit in Postgres until Elasticsearch had stored the change. A search may not find it yet.",
			Buckets: delayBuckets,
		}),
	}
	prometheus.WrapRegistererWith(prometheus.Labels{"index": index}, registry).MustRegister(
		events, m.batchDuration, m.indexedDelay, s.delay,
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "indexer_elasticsearch_retries_total",
			Help: "Requests to Elasticsearch that were sent again, in whole or in part.",
		}, func() float64 { return float64(es.Retries()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "indexer_searchable_pending_seconds",
			Help: "Time since the commit of the sampled change that no search has found yet, 0 if there is none.",
		}, s.pending),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "indexer_elasticsearch_nodes",
			Help: "Nodes in the Elasticsearch cluster, 0 if none of them can tell.",
		}, n.count),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "indexer_elasticsearch_nodes_configured",
			Help: "Elasticsearch nodes that the indexer was given.",
		}, func() float64 { return float64(len(n.Nodes)) }),
		expiries{},
	)
	return m
}

// expiries reports the certificates that have been seen so far.
type expiries struct{}

var expiryDesc = prometheus.NewDesc("indexer_certificate_expiry_timestamp_seconds",
	"When the certificate ends that a server showed last, or the indexer's own.", []string{"server"}, nil)

func (expiries) Describe(descs chan<- *prometheus.Desc) { descs <- expiryDesc }

func (expiries) Collect(metrics chan<- prometheus.Metric) {
	for server, end := range pipeline.CertificateExpiries() {
		metrics <- prometheus.MustNewConstMetric(expiryDesc, prometheus.GaugeValue, float64(end.Unix()), server)
	}
}

// listenMetrics takes the first free address. Metrics are not worth stopping
// for, so without one it returns nil.
func listenMetrics(addresses []string) net.Listener {
	if len(addresses) == 0 {
		return nil
	}
	var lastErr error
	for _, address := range addresses {
		listener, err := net.Listen("tcp", address)
		if err == nil {
			log.Printf("metrics on http://%s/metrics", listener.Addr())
			return listener
		}
		lastErr = err
	}
	log.Printf("no metrics, every address is taken: %v", lastErr)
	return nil
}

// serve answers until the listener is closed.
func (m *metrics) serve(listener net.Listener) {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{}))
	server := http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	if err := server.Serve(listener); !errors.Is(err, net.ErrClosed) {
		log.Printf("metrics stopped: %v", err)
	}
}

// delay is never negative, even if the clocks of Postgres and this host differ.
func delay(from, to time.Time) float64 { return max(0, to.Sub(from).Seconds()) }

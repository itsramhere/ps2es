package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"

	"elastic-proj/internal/esbulk"
	"elastic-proj/internal/pipeline"
)

type config struct {
	dsn           string
	kafka         pipeline.Kafka
	elasticsearch esbulk.Cluster
	topic         string
	dlq           string
	index         string
	alias         string
	group         string
	batchRecords  int
	batchBytes    int
	metrics       []string // addresses to try in turn for the metrics; none turns them off
}

// defaultMetrics leaves room for several indexers side by side, for example
// while an index is being replaced. deploy/monitoring/prometheus.yml lists the
// same ports.
const defaultMetrics = "127.0.0.1:9101-9104"

// parseConfig reads command-line flags. Environment variables, read through
// getenv, replace the built-in connection defaults.
func parseConfig(args []string, getenv func(string) string, out io.Writer) (config, error) {
	env := pipeline.Env(getenv)
	var c config
	var brokers, elasticsearch, metrics string
	fs := flag.NewFlagSet("indexer", flag.ContinueOnError)
	fs.SetOutput(out)
	// The default is not shown, because the environment's may hold a password.
	fs.StringVar(&c.dsn, "dsn", "", "Postgres connection URL, of the primary (default $DATABASE_URL, else the local stack)")
	fs.StringVar(&brokers, "brokers", env("KAFKA_BROKERS", pipeline.Brokers), "comma-separated Kafka brokers, or $KAFKA_BROKERS")
	fs.StringVar(&elasticsearch, "elasticsearch", env("ELASTICSEARCH_URL", pipeline.ElasticsearchURL), "comma-separated URLs of Elasticsearch nodes, or $ELASTICSEARCH_URL")
	fs.StringVar(&c.topic, "topic", pipeline.Topic, "change topic to read")
	fs.StringVar(&c.dlq, "dlq", "", "dead-letter topic (default <topic>.dlq)")
	fs.StringVar(&c.index, "index", pipeline.Index, "index to write, created if absent")
	fs.StringVar(&c.alias, "alias", pipeline.Alias, "read alias, created if absent")
	fs.StringVar(&c.group, "group", "", "consumer group (default indexer-<index>, so that each index has its own offsets)")
	fs.IntVar(&c.batchRecords, "batch-records", 1000, "most events per batch")
	fs.IntVar(&c.batchBytes, "batch-bytes", 5<<20, "most bytes per bulk request")
	fs.StringVar(&metrics, "metrics", defaultMetrics, "address to serve Prometheus metrics on: the first free port of the range; empty turns them off")
	if err := fs.Parse(args); err != nil {
		return config{}, err
	}
	if fs.NArg() > 0 {
		return config{}, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	if c.dsn == "" {
		c.dsn = env("DATABASE_URL", pipeline.DatabaseURL)
	}
	var err error
	if c.kafka, err = pipeline.KafkaFrom(brokers, getenv); err != nil {
		return config{}, err
	}
	if c.elasticsearch, err = pipeline.ElasticsearchFrom(elasticsearch, getenv); err != nil {
		return config{}, err
	}
	if c.metrics, err = metricsAddresses(metrics); err != nil {
		return config{}, err
	}
	if c.dlq == "" {
		c.dlq = c.topic + ".dlq"
	}
	if c.group == "" {
		c.group = pipeline.Group(c.index)
	}
	return c, c.validate()
}

func (c config) validate() error {
	switch {
	case c.topic == "" || c.index == "" || c.alias == "":
		return errors.New("topic, index and alias must not be empty")
	case c.topic == c.dlq:
		return errors.New("topic and dlq must differ")
	case c.batchRecords < 1 || c.batchBytes < 1:
		return errors.New("batch-records and batch-bytes must be positive")
	}
	return nil
}

// metricsAddresses expands host:port or host:first-last.
func metricsAddresses(raw string) ([]string, error) {
	if raw == "" {
		return nil, nil
	}
	host, ports, err := net.SplitHostPort(raw)
	if err != nil {
		return nil, fmt.Errorf("metrics: %w", err)
	}
	from, to, isRange := strings.Cut(ports, "-")
	if !isRange {
		to = from
	}
	first, err1 := strconv.ParseUint(from, 10, 16)
	last, err2 := strconv.ParseUint(to, 10, 16)
	if err1 != nil || err2 != nil || first > last {
		return nil, fmt.Errorf("metrics: %q is not a port or a range of ports", ports)
	}
	var addresses []string
	for port := first; port <= last; port++ {
		addresses = append(addresses, net.JoinHostPort(host, strconv.FormatUint(port, 10)))
	}
	return addresses, nil
}

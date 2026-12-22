package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"strings"
)

type config struct {
	brokers       []string
	elasticsearch string
	topic         string
	dlq           string
	index         string
	alias         string
	group         string
	batchRecords  int
	batchBytes    int
}

// parseConfig reads command-line flags. Environment variables, read through
// getenv, replace the built-in connection defaults.
func parseConfig(args []string, getenv func(string) string, out io.Writer) (config, error) {
	env := func(name, fallback string) string {
		if v := getenv(name); v != "" {
			return v
		}
		return fallback
	}
	var c config
	var brokers string
	fs := flag.NewFlagSet("indexer", flag.ContinueOnError)
	fs.SetOutput(out)
	fs.StringVar(&brokers, "brokers", env("KAFKA_BROKERS", "localhost:9092"), "comma-separated Kafka brokers, or $KAFKA_BROKERS")
	fs.StringVar(&c.elasticsearch, "elasticsearch", env("ELASTICSEARCH_URL", "http://127.0.0.1:9200"), "Elasticsearch URL, or $ELASTICSEARCH_URL")
	fs.StringVar(&c.topic, "topic", "cdc.public.products", "change topic to read")
	fs.StringVar(&c.dlq, "dlq", "", "dead-letter topic (default <topic>.dlq)")
	fs.StringVar(&c.index, "index", "products_v1", "index to write, created if absent")
	fs.StringVar(&c.alias, "alias", "products_read", "read alias, created if absent")
	fs.StringVar(&c.group, "group", "", "consumer group (default indexer-<index>, so that each index has its own offsets)")
	fs.IntVar(&c.batchRecords, "batch-records", 1000, "most events per batch")
	fs.IntVar(&c.batchBytes, "batch-bytes", 5<<20, "most bytes per bulk request")
	if err := fs.Parse(args); err != nil {
		return config{}, err
	}
	if fs.NArg() > 0 {
		return config{}, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	c.brokers = strings.Split(brokers, ",")
	if c.dlq == "" {
		c.dlq = c.topic + ".dlq"
	}
	if c.group == "" {
		c.group = "indexer-" + c.index
	}
	return c, c.validate()
}

func (c config) validate() error {
	u, err := url.Parse(c.elasticsearch)
	switch {
	case err != nil:
		return fmt.Errorf("elasticsearch: %w", err)
	case u.Scheme != "http" && u.Scheme != "https" || u.Host == "":
		return errors.New("elasticsearch must be an http or https URL")
	case c.topic == "" || c.index == "" || c.alias == "":
		return errors.New("topic, index and alias must not be empty")
	case c.topic == c.dlq:
		return errors.New("topic and dlq must differ")
	case c.batchRecords < 1 || c.batchBytes < 1:
		return errors.New("batch-records and batch-bytes must be positive")
	}
	return nil
}

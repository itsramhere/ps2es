package main

import (
	"errors"
	"flag"
	"fmt"
	"io"

	"elastic-proj/internal/esbulk"
	"elastic-proj/internal/pipeline"
	"elastic-proj/internal/reconcile"
)

type config struct {
	dsn           string
	kafka         pipeline.Kafka
	elasticsearch esbulk.Cluster
	reconcile.Config
}

// parseConfig reads command-line flags. Environment variables, read through
// getenv, replace the built-in connection defaults.
func parseConfig(args []string, getenv func(string) string, out io.Writer) (config, error) {
	env := pipeline.Env(getenv)
	var c config
	var brokers, elasticsearch string
	fs := flag.NewFlagSet("reconciler", flag.ContinueOnError)
	fs.SetOutput(out)
	// The default is not shown, because the environment's may hold a password.
	fs.StringVar(&c.dsn, "dsn", "", "Postgres connection URL (default $DATABASE_URL, else the local stack)")
	fs.StringVar(&brokers, "brokers", env("KAFKA_BROKERS", pipeline.Brokers), "comma-separated Kafka brokers, or $KAFKA_BROKERS")
	fs.StringVar(&elasticsearch, "elasticsearch", env("ELASTICSEARCH_URL", pipeline.ElasticsearchURL), "comma-separated URLs of Elasticsearch nodes, or $ELASTICSEARCH_URL")
	fs.StringVar(&c.Topic, "topic", pipeline.Topic, "change topic that the indexer reads")
	fs.StringVar(&c.Index, "index", pipeline.Index, "index to check (not an alias)")
	fs.StringVar(&c.Group, "group", "", "consumer group of the index's indexer (default indexer-<index>)")
	fs.StringVar(&c.Slot, "slot", pipeline.Slot, "Debezium's replication slot")
	fs.BoolVar(&c.Repair, "repair", false, "repair the differences found; without it nothing is changed")
	fs.IntVar(&c.PageSize, "page-size", reconcile.PageSize, "rows or documents read at once")
	fs.DurationVar(&c.SettleTimeout, "settle-timeout", reconcile.SettleTimeout, "give up when the pipeline makes no progress for this long")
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
	if c.Group == "" {
		c.Group = pipeline.Group(c.Index)
	}
	return c, c.validate()
}

func (c config) validate() error {
	switch {
	case c.Topic == "" || c.Index == "" || c.Slot == "":
		return errors.New("topic, index and slot must not be empty")
	case c.PageSize < 1 || c.PageSize > 10_000:
		return errors.New("page-size must be between 1 and 10000") // Elasticsearch returns no more
	case c.SettleTimeout < reconcile.MinSettleTimeout:
		return fmt.Errorf("settle-timeout must be at least %s", reconcile.MinSettleTimeout)
	}
	return nil
}

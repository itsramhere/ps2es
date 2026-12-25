package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"elastic-proj/internal/esbulk"
	"elastic-proj/internal/pipeline"
	"elastic-proj/internal/reconcile"
	"elastic-proj/internal/transform"
)

const usage = `usage:
  reindexer build  -index NAME [flags]   create an index and fill it from Postgres
  reindexer switch -index NAME [flags]   point the read alias to an index

Run "reindexer build -h" or "reindexer switch -h" for the flags.
`

type config struct {
	command       string // "build" or "switch"
	dsn           string
	kafka         pipeline.Kafka
	elasticsearch esbulk.Cluster
	topic         string
	index         string
	alias         string
	group         string

	// build
	mapping    []byte // the body that creates the index
	ownMapping bool   // mapping is not the built-in one
	pageSize   int

	// switch
	slot          string
	settleTimeout time.Duration
	force         bool
}

// parseConfig reads the subcommand and its flags. Environment variables, read
// through getenv, replace the built-in connection defaults.
func parseConfig(args []string, getenv func(string) string, out io.Writer) (config, error) {
	if len(args) == 0 {
		fmt.Fprint(out, usage)
		return config{}, errors.New("no subcommand")
	}
	env := pipeline.Env(getenv)
	c := config{command: args[0], mapping: transform.Index}
	var brokers, elasticsearch, mapping string
	fs := flag.NewFlagSet("reindexer "+c.command, flag.ContinueOnError)
	fs.SetOutput(out)
	// The default is not shown, because the environment's may hold a password.
	fs.StringVar(&c.dsn, "dsn", "", "Postgres connection URL (default $DATABASE_URL, else the local stack)")
	fs.StringVar(&brokers, "brokers", env("KAFKA_BROKERS", pipeline.Brokers), "comma-separated Kafka brokers, or $KAFKA_BROKERS")
	fs.StringVar(&elasticsearch, "elasticsearch", env("ELASTICSEARCH_URL", pipeline.ElasticsearchURL), "comma-separated URLs of Elasticsearch nodes, or $ELASTICSEARCH_URL")
	fs.StringVar(&c.topic, "topic", pipeline.Topic, "change topic that the indexer reads")
	fs.StringVar(&c.index, "index", "", "index to work on (required)")
	fs.StringVar(&c.alias, "alias", pipeline.Alias, "read alias")
	fs.StringVar(&c.group, "group", "", "consumer group of the index's indexer (default indexer-<index>)")
	switch c.command {
	case "build":
		fs.StringVar(&mapping, "mapping", "", "JSON file that creates the index (default: the built-in mapping)")
		fs.IntVar(&c.pageSize, "page-size", reconcile.PageSize, "rows read at once")
	case "switch":
		fs.StringVar(&c.slot, "slot", pipeline.Slot, "Debezium's replication slot")
		fs.DurationVar(&c.settleTimeout, "settle-timeout", reconcile.SettleTimeout, "give up when the pipeline makes no progress for this long; a category or brand with many products needs longer")
		fs.BoolVar(&c.force, "force", false, "skip the checks: the index may be incomplete or no longer updated")
	case "-h", "-help", "--help":
		fmt.Fprint(out, usage)
		return config{}, flag.ErrHelp
	default:
		fmt.Fprint(out, usage)
		return config{}, fmt.Errorf("unknown subcommand %q", c.command)
	}
	if err := fs.Parse(args[1:]); err != nil {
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
	if c.group == "" {
		c.group = pipeline.Group(c.index)
	}
	if mapping != "" {
		if c.mapping, err = readMapping(mapping); err != nil {
			return config{}, err
		}
		c.ownMapping = true
	}
	return c, c.validate()
}

func (c config) validate() error {
	switch {
	case c.index == "":
		return errors.New("-index is required")
	case c.topic == "" || c.alias == "":
		return errors.New("topic and alias must not be empty")
	case c.index == c.alias:
		return errors.New("index must name an index, not the alias")
	case c.command == "build" && c.pageSize < 1:
		return errors.New("page-size must be positive")
	case c.command == "switch" && c.slot == "":
		return errors.New("slot must not be empty")
	case c.command == "switch" && c.settleTimeout < reconcile.MinSettleTimeout:
		return fmt.Errorf("settle-timeout must be at least %s", reconcile.MinSettleTimeout)
	}
	return nil
}

// readMapping refuses a file without mappings: Elasticsearch would accept an
// empty one and then guess the type of each field.
func readMapping(file string) ([]byte, error) {
	body, err := os.ReadFile(file)
	if err != nil {
		return nil, fmt.Errorf("mapping: %w", err)
	}
	var index struct {
		Mappings map[string]any `json:"mappings"`
	}
	if err := json.Unmarshal(body, &index); err != nil {
		return nil, fmt.Errorf("mapping %s: %w", file, err)
	}
	if len(index.Mappings) == 0 {
		return nil, fmt.Errorf(`mapping %s has no "mappings"; it must be a whole index body like internal/transform/index.json`, file)
	}
	return body, nil
}

// flags returns the flags that make another command work on index. Connection
// settings are left out, because they may hold a password.
func (c config) flags(index, group string) string {
	flags := "-index " + index
	if group != pipeline.Group(index) {
		flags += " -group " + group
	}
	if c.topic != pipeline.Topic {
		flags += " -topic " + c.topic
	}
	if c.alias != pipeline.Alias {
		flags += " -alias " + c.alias
	}
	return flags
}

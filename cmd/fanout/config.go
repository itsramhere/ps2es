package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"math"

	"elastic-proj/internal/pipeline"
)

type config struct {
	dsn       string
	kafka     pipeline.Kafka
	rate      float64 // products per second, 0 = unlimited
	batchRows int
	slot      string
}

// parseConfig reads command-line flags. Environment variables, read through
// getenv, replace the built-in connection defaults.
func parseConfig(args []string, getenv func(string) string, out io.Writer) (config, error) {
	env := pipeline.Env(getenv)
	var c config
	var brokers string
	fs := flag.NewFlagSet("fanout", flag.ContinueOnError)
	fs.SetOutput(out)
	// The default is not shown, because the environment's may hold a password.
	fs.StringVar(&c.dsn, "dsn", "", "Postgres connection URL (default $DATABASE_URL, else the local stack)")
	fs.StringVar(&brokers, "brokers", env("KAFKA_BROKERS", pipeline.Brokers), "comma-separated Kafka brokers, or $KAFKA_BROKERS")
	fs.Float64Var(&c.rate, "rate", 500, "most products to touch per second, 0 for unlimited")
	fs.IntVar(&c.batchRows, "batch-rows", 100, "most products to touch, and so to lock, in one transaction")
	fs.StringVar(&c.slot, "slot", pipeline.Slot, "Debezium's replication slot; fanout pauses while over half of the log that Postgres may keep for it is in use")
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
	return c, c.validate()
}

func (c config) validate() error {
	switch {
	case c.rate < 0 || math.IsNaN(c.rate) || math.IsInf(c.rate, 0):
		return errors.New("rate must be a finite number, 0 or more")
	case c.batchRows < 1 || c.batchRows > 10_000:
		return errors.New("batch-rows must be between 1 and 10000")
	case c.slot == "":
		return errors.New("slot must not be empty")
	}
	return nil
}

package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"time"
)

type config struct {
	dsn             string
	rate            float64 // operations per second across all workers, 0 = unlimited
	duration        time.Duration
	workers         int
	mix             mix
	seed            uint64
	descriptionSize int
	vocabulary      int
}

const defaultMix = "insert=40,update=40,delete=10,reinsert=10"

// parseConfig reads command-line flags. defaultDSN is used when -dsn is absent.
func parseConfig(args []string, defaultDSN string, out io.Writer) (config, error) {
	var c config
	var mixSpec string
	fs := flag.NewFlagSet("loadgen", flag.ContinueOnError)
	fs.SetOutput(out)
	fs.StringVar(&c.dsn, "dsn", "", "Postgres connection URL (default $DATABASE_URL, else the local stack)")
	fs.Float64Var(&c.rate, "rate", 50, "operations per second across all workers, 0 for unlimited")
	fs.DurationVar(&c.duration, "duration", 30*time.Second, "how long to run, 0 to run until interrupted")
	fs.IntVar(&c.workers, "workers", 4, "concurrent workers")
	fs.StringVar(&mixSpec, "mix", defaultMix, "relative weights of the operations; details=N also changes names and descriptions of categories and brands")
	fs.Uint64Var(&c.seed, "seed", 1, "random seed")
	fs.IntVar(&c.descriptionSize, "description-size", 4096, "bytes per product description; above about 2000 Postgres stores it out of line (TOAST)")
	fs.IntVar(&c.vocabulary, "vocabulary", 0, "number of different words in descriptions; 0 makes up every word, so that nearly all differ, which is hard work for Elasticsearch")
	if err := fs.Parse(args); err != nil {
		return config{}, err
	}
	if fs.NArg() > 0 {
		return config{}, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	if c.dsn == "" {
		c.dsn = defaultDSN
	}
	m, err := parseMix(mixSpec)
	if err != nil {
		return config{}, err
	}
	c.mix = m
	return c, c.validate()
}

func (c config) validate() error {
	switch {
	case c.dsn == "":
		return errors.New("dsn must not be empty")
	case c.rate < 0 || math.IsNaN(c.rate) || math.IsInf(c.rate, 0):
		return errors.New("rate must be a finite number, 0 or more")
	case c.duration < 0:
		return errors.New("duration must not be negative")
	case c.workers < 1 || c.workers > 90:
		// Postgres allows 100 connections by default.
		return errors.New("workers must be between 1 and 90")
	case c.descriptionSize < 1 || c.descriptionSize > 1<<20:
		return errors.New("description-size must be between 1 and 1048576")
	case c.vocabulary < 0 || c.vocabulary > 1_000_000:
		return errors.New("vocabulary must be between 0 and 1000000")
	case c.mix.total() == 0:
		return errors.New("mix must give at least one operation a positive weight")
	}
	return nil
}

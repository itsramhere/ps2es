// Command fanout passes changes of categories and brands on to their products.
//
// A search document holds the name and description of its product's category and
// brand. When one of these changes, fanout updates every product that refers to it
// without changing anything. Each update is a new event, for which the indexers
// write the document again, with the new details and a higher version.
//
// It delivers at least once: after a crash it touches some products again. More
// processes share the topics' partitions.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"golang.org/x/time/rate"

	"elastic-proj/internal/pipeline"
	"elastic-proj/internal/products"
)

const (
	// kafkaSetupTimeout bounds the checks before consuming starts.
	kafkaSetupTimeout = 30 * time.Second

	// rebalanceTimeout is how long another fanout that joins or leaves waits for
	// this one to finish its batch. With the usual minute, two of them could throw
	// each other out of the group for ever: each would repeat the batch that the
	// other was not allowed to commit. A crashed one is noticed much sooner.
	rebalanceTimeout = time.Hour
)

func main() {
	log.SetFlags(log.Ltime)
	log.SetPrefix("fanout: ")

	cfg, err := parseConfig(os.Args[1:], os.Getenv, os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		log.Print(err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// A second signal kills the process in the usual way.
	context.AfterFunc(ctx, stop)

	if err := run(ctx, cfg); err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, cfg config) error {
	db, err := pipeline.ConnectPostgres(ctx, cfg.dsn)
	if err != nil {
		return err
	}
	defer db.Close()

	var topics []string
	for _, ref := range products.References {
		topics = append(topics, ref.Topic)
	}
	if err := checkTopics(ctx, cfg, append(topics, pipeline.DeadLetterTopic)); err != nil {
		return err
	}
	events, err := pipeline.NewConsumer(cfg.brokers, pipeline.FanoutGroup, pipeline.DeadLetterTopic, topics,
		kgo.RebalanceTimeout(rebalanceTimeout))
	if err != nil {
		return err
	}
	defer events.Close()

	limit := rate.Inf
	if cfg.rate > 0 {
		limit = rate.Limit(cfg.rate)
	}
	log.Printf("passing on changes of %v as group %s", topics, pipeline.FanoutGroup)
	f := fanout{cfg: cfg, events: events, db: db, pace: rate.NewLimiter(limit, cfg.batchRows)}
	start := time.Now()
	err = events.Run(ctx, batchRecords, f.process)
	log.Printf("stopped after %s: %s", time.Since(start).Round(time.Millisecond), f.stats)
	return err
}

func checkTopics(ctx context.Context, cfg config, topics []string) error {
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.brokers...))
	if err != nil {
		return fmt.Errorf("kafka client: %w", err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(ctx, kafkaSetupTimeout)
	defer cancel()
	return pipeline.CheckTopics(ctx, kadm.NewClient(client), topics...)
}

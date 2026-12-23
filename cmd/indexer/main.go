// Command indexer copies product changes from Kafka to Elasticsearch. It adds the
// details of each product's category and brand, which it reads from Postgres.
//
// It delivers at least once. Every document carries the version of the change
// that wrote it, so repeated or late events never undo newer ones. To scale,
// run more processes with the same flags: they share the topic's partitions.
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

	"elastic-proj/internal/esbulk"
	"elastic-proj/internal/pipeline"
)

// kafkaSetupTimeout bounds the checks before consuming starts.
const kafkaSetupTimeout = 30 * time.Second

func main() {
	log.SetFlags(log.Ltime)
	log.SetPrefix("indexer: ")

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

	if err := run(ctx, cfg); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, cfg config) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	es := esbulk.New(cfg.elasticsearch, cfg.batchBytes)
	sampler := newSampler(cfg.elasticsearch, cfg.index)
	metrics := newMetrics(cfg.index, es, sampler)
	if listener := listenMetrics(cfg.metrics); listener != nil {
		defer listener.Close()
		go metrics.serve(listener)
		go sampler.run(ctx)
	}
	db, err := pipeline.ConnectPostgres(ctx, cfg.dsn)
	if err == nil {
		defer db.Close()
		err = setup(ctx, cfg, es)
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}

	events, err := pipeline.NewConsumer(cfg.brokers, cfg.group, cfg.dlq, []string{cfg.topic})
	if err != nil {
		return err
	}
	defer events.Close()

	log.Printf("indexing %s into %s as group %s", cfg.topic, cfg.index, cfg.group)
	start := time.Now()
	ix := indexer{cfg: cfg, events: events, db: db, es: es, metrics: metrics, sampler: sampler, lastProgress: start}
	err = events.Run(ctx, cfg.batchRecords, ix.process)
	log.Printf("stopped after %s: %s", time.Since(start).Round(time.Millisecond), ix.stats)
	return err
}

func setup(ctx context.Context, cfg config, es *esbulk.Client) error {
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.brokers...))
	if err != nil {
		return fmt.Errorf("kafka client: %w", err)
	}
	defer client.Close()
	admin := kadm.NewClient(client)

	kafkaCtx, cancel := context.WithTimeout(ctx, kafkaSetupTimeout)
	defer cancel()
	if err := pipeline.CheckTopics(kafkaCtx, admin, cfg.topic, cfg.dlq); err != nil {
		return err
	}
	committed, err := hasCommitted(kafkaCtx, admin, cfg.group, cfg.topic)
	if err != nil {
		return err
	}
	return ensureIndex(ctx, es, cfg.index, cfg.alias, cfg.group, committed)
}

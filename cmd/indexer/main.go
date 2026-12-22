// Command indexer copies product changes from Kafka to Elasticsearch.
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
)

const (
	// A crashed indexer's partitions move to another one after this long.
	sessionTimeout = 10 * time.Second

	// kafkaSetupTimeout bounds the checks before consuming starts.
	kafkaSetupTimeout = 30 * time.Second

	// A dead letter is a whole event plus headers, so it can be a little larger
	// than the largest event. The dead-letter topic accepts the same size.
	maxDeadLetterBytes = 2 << 20
)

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
	if err := setup(ctx, cfg, es); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}

	kafka, err := newKafka(cfg)
	if err != nil {
		return err
	}
	defer kafka.CloseAllowingRebalance()

	log.Printf("indexing %s into %s as group %s", cfg.topic, cfg.index, cfg.group)
	ix := indexer{cfg: cfg, kafka: kafka, es: es, metrics: metrics, sampler: sampler}
	start := time.Now()
	err = ix.run(ctx)
	log.Printf("stopped after %s: %s", time.Since(start).Round(time.Millisecond), ix.stats)
	return err
}

// newKafka returns the client that reads the changes, commits their offsets and
// writes the dead letters.
func newKafka(cfg config) (*kgo.Client, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.brokers...),
		kgo.ConsumeTopics(cfg.topic),
		kgo.ConsumerGroup(cfg.group),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.SessionTimeout(sessionTimeout),
		// setup has just used the same connection settings, so a broker that hangs
		// up at once is going down or coming up, and does not refuse the client.
		kgo.AlwaysRetryEOF(),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchMaxBytes(maxDeadLetterBytes),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka client: %w", err)
	}
	return client, nil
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
	if err := checkTopics(kafkaCtx, admin, cfg.topic, cfg.dlq); err != nil {
		return err
	}
	committed, err := hasCommitted(kafkaCtx, admin, cfg.group, cfg.topic)
	if err != nil {
		return err
	}
	return ensureIndex(ctx, es, cfg.index, cfg.alias, cfg.group, committed)
}

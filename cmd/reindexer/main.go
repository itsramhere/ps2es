// Command reindexer replaces the index behind the read alias while reads and
// writes continue.
//
// "build" creates an index and fills it from Postgres. An ordinary indexer then
// keeps it up to date. "switch" checks the index and moves the read alias to it,
// or back to the old one.
//
// It exits with 0 if it did what was asked, 1 if it failed or refused, 2 for
// wrong flags, and 3 if the index was built but some rows cannot be indexed.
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

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"elastic-proj/internal/esbulk"
)

const (
	exitDone     = 0
	exitFailed   = 1
	exitUsage    = 2
	exitRejected = 3
)

const (
	connectTimeout = 10 * time.Second
	kafkaTimeout   = 30 * time.Second
	bulkBytes      = 5 << 20
)

func main() {
	log.SetFlags(log.Ltime)
	log.SetPrefix("reindexer: ")

	cfg, err := parseConfig(os.Args[1:], os.Getenv, os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		log.Print(err)
		os.Exit(exitUsage)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// A second signal kills the process in the usual way.
	context.AfterFunc(ctx, stop)

	code, err := run(ctx, cfg)
	if err != nil {
		if ctx.Err() != nil {
			err = errors.New("interrupted; run the same command again to finish")
		}
		log.Print(err)
		code = exitFailed
	}
	os.Exit(code)
}

func run(ctx context.Context, cfg config) (int, error) {
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.brokers...))
	if err != nil {
		return 0, fmt.Errorf("kafka client: %w", err)
	}
	defer client.Close()
	r := &reindexer{cfg: cfg, kafka: kadm.NewClient(client), es: esbulk.New(cfg.elasticsearch, bulkBytes)}
	if cfg.command == "switch" {
		return exitDone, r.switchAlias(ctx)
	}
	rejected, err := r.build(ctx)
	if rejected > 0 {
		return exitRejected, err
	}
	return exitDone, err
}

type reindexer struct {
	cfg   config
	kafka *kadm.Client
	es    *esbulk.Client
}

func (r *reindexer) connect(ctx context.Context) (*pgx.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	db, err := pgx.Connect(ctx, r.cfg.dsn)
	if err != nil {
		return nil, fmt.Errorf("connect to Postgres: %w", err)
	}
	return db, nil
}

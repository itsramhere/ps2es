// Command reconciler checks that Elasticsearch holds the same products as
// Postgres. With -repair it also fixes what differs.
//
// It exits with 0 if the two match or everything was repaired, 1 if differences
// remain, 2 for wrong flags, and 3 if it could not tell.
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
	"elastic-proj/internal/reconcile"
)

const (
	connectTimeout = 10 * time.Second
	bulkBytes      = 5 << 20
)

func main() {
	log.SetFlags(log.Ltime)
	log.SetPrefix("reconciler: ")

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

	report, err := run(ctx, cfg)
	switch {
	case err != nil && ctx.Err() != nil:
		log.Print("interrupted")
	case err != nil:
		log.Printf("could not determine: %v", err)
	default:
		printReport(os.Stdout, report, cfg.Repair)
	}
	os.Exit(exitCode(report, err))
}

func run(ctx context.Context, cfg config) (reconcile.Report, error) {
	connectCtx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	db, err := pgx.Connect(connectCtx, cfg.dsn)
	if err != nil {
		return reconcile.Report{}, fmt.Errorf("connect to Postgres: %w", err)
	}
	defer db.Close(context.WithoutCancel(ctx))
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.brokers...))
	if err != nil {
		return reconcile.Report{}, fmt.Errorf("kafka client: %w", err)
	}
	defer client.Close()
	return reconcile.Run(ctx, cfg.Config, db, kadm.NewClient(client), esbulk.New(cfg.elasticsearch, bulkBytes))
}

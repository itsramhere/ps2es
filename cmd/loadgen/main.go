// Command loadgen makes inserts, updates, deletes and delete-then-reinserts in
// the products table. On request it also changes categories and brands.
//
// The seed fixes each worker's choices for a given starting table. Which worker
// gets which time slot, and so the overall order, still varies between runs.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/time/rate"

	"elastic-proj/internal/pipeline"
)

func main() {
	log.SetFlags(0)
	log.SetPrefix("loadgen: ")

	defaultDSN := pipeline.Env(os.Getenv)("DATABASE_URL", pipeline.DatabaseURL)
	cfg, err := parseConfig(os.Args[1:], defaultDSN, os.Stderr)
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

	if err := run(ctx, cfg, os.Stdout); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, cfg config, out io.Writer) error {
	poolConfig, err := pgxpool.ParseConfig(cfg.dsn)
	if err != nil {
		return fmt.Errorf("parse dsn: %w", err)
	}
	poolConfig.MaxConns = int32(cfg.workers)
	db, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer db.Close()

	if err := createDetails(ctx, db); err != nil {
		return err
	}
	ids, err := existingIDs(ctx, db, 100_000)
	if err != nil {
		return fmt.Errorf("read existing ids: %w", err)
	}

	words := vocabulary(cfg.vocabulary)
	workers := make([]*worker, cfg.workers)
	for i := range workers {
		workers[i] = &worker{
			db:              db,
			rand:            rand.New(rand.NewPCG(cfg.seed, uint64(i))),
			mix:             cfg.mix,
			descriptionSize: cfg.descriptionSize,
			words:           words,
		}
	}
	for _, id := range ids {
		w := workers[id%int64(len(workers))]
		w.ids = append(w.ids, id)
	}

	wait := func(context.Context) error { return nil }
	if cfg.rate > 0 {
		wait = rate.NewLimiter(rate.Limit(cfg.rate), 1).Wait
	}
	if cfg.duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.duration)
		defer cancel()
	}

	start := time.Now()
	var wg sync.WaitGroup
	for _, w := range workers {
		wg.Go(func() { w.run(ctx, wait) })
	}
	wg.Wait()

	var total stats
	for _, w := range workers {
		total.add(w.stats)
	}
	printSummary(out, total, time.Since(start))
	if total.errors > 0 {
		return fmt.Errorf("%d operations failed", total.errors)
	}
	return nil
}

func printSummary(out io.Writer, s stats, elapsed time.Duration) {
	sum := 0
	for op, n := range s.done {
		fmt.Fprintf(out, "%-9s %d\n", operation(op), n)
		sum += n
	}
	fmt.Fprintf(out, "missing   %d\nerrors    %d\n", s.missing, s.errors)
	fmt.Fprintf(out, "total     %d in %s (%.1f ops/s)\n", sum, elapsed.Round(time.Millisecond), float64(sum)/elapsed.Seconds())
}

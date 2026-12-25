// Command backup copies the whole of Postgres to a directory once a day, checks every copy,
// and removes copies and log that are no longer needed. Together with the log that Postgres
// itself archives there, a copy can be brought to any later moment, see deploy/restore.sh.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type config struct {
	dsn     string
	dir     string
	keep    int
	every   time.Duration
	once    bool
	metrics string
}

func parseConfig(args []string, getenv func(string) string, out io.Writer) (config, error) {
	var c config
	fs := flag.NewFlagSet("backup", flag.ContinueOnError)
	fs.SetOutput(out)
	fs.StringVar(&c.dsn, "dsn", "", "Postgres connection URL of an account that may replicate (default $DATABASE_URL)")
	fs.StringVar(&c.dir, "dir", "/backup", "directory for the backups, on another machine")
	fs.IntVar(&c.keep, "keep", 7, "how many backups to keep")
	fs.DurationVar(&c.every, "every", 24*time.Hour, "time between two backups")
	fs.BoolVar(&c.once, "once", false, "make one backup now and end")
	fs.StringVar(&c.metrics, "metrics", ":9105", "address to serve Prometheus metrics on; empty turns them off")
	if err := fs.Parse(args); err != nil {
		return config{}, err
	}
	if c.dsn == "" {
		c.dsn = getenv("DATABASE_URL")
	}
	switch {
	case fs.NArg() > 0:
		return config{}, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	case c.dsn == "":
		return config{}, errors.New("-dsn or $DATABASE_URL must be set")
	case c.keep < 1:
		return config{}, errors.New("-keep must be at least 1")
	case c.every <= 0:
		return config{}, errors.New("-every must be positive")
	}
	return c, nil
}

func main() {
	log.SetFlags(log.Ltime)
	log.SetPrefix("backup: ")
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
	if err := run(ctx, cfg); err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}

// retryAfter is the wait after a backup that failed.
const retryAfter = 10 * time.Minute

func run(ctx context.Context, cfg config) error {
	identify, cancel := context.WithTimeout(ctx, 30*time.Second)
	system, err := identifySystem(identify, cfg.dsn)
	cancel()
	if err != nil {
		return err
	}
	s := store{dir: cfg.dir, system: system, keep: cfg.keep}
	if cfg.once {
		return s.add(ctx, cfg.dsn)
	}
	if cfg.metrics != "" {
		listener, err := net.Listen("tcp", cfg.metrics)
		if err != nil {
			return err
		}
		defer listener.Close()
		registry := prometheus.NewRegistry()
		registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "backup_last_success_timestamp_seconds",
			Help: "When the newest complete and checked backup ended, 0 if there is none.",
		}, func() float64 {
			newest, err := s.newest()
			if err != nil {
				log.Printf("read the backups: %v", err)
			}
			if newest.IsZero() {
				return 0
			}
			return float64(newest.Unix())
		}))
		mux := http.NewServeMux()
		mux.Handle("GET /metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
		go http.Serve(listener, mux)
	}
	for {
		newest, err := s.newest()
		if err != nil {
			return err
		}
		wait := time.Until(newest.Add(cfg.every))
		if wait <= 0 {
			if err := s.add(ctx, cfg.dsn); err == nil {
				continue
			} else if ctx.Err() != nil {
				return ctx.Err()
			} else {
				log.Printf("%v; next try in %s", err, retryAfter)
				wait = retryAfter
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
}

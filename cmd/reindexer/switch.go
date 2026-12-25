package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"slices"
	"strings"
	"time"

	"elastic-proj/internal/esindex"
	"elastic-proj/internal/pipeline"
	"elastic-proj/internal/reconcile"
)

// aliasTimeout bounds the requests around the move of the alias, with their
// retries. A cluster needs over a minute and a half if its master has just frozen.
const aliasTimeout = 3 * time.Minute

// switchAlias points the read alias to the index, and only there. Unless
// forced, it first makes sure that the index is complete and kept up to date.
// Going back is the same operation with the old index.
func (r *reindexer) switchAlias(ctx context.Context) error {
	alias, err := r.target(ctx)
	if err != nil {
		return err
	}
	if alias.OnlyShows(r.cfg.index) {
		fmt.Printf("alias %s already points to %s, nothing changed\n", r.cfg.alias, r.cfg.index)
		return nil
	}
	// A forced switch must work while Postgres or Kafka is down.
	if r.cfg.force {
		log.Print("checks skipped")
	} else if err := r.check(ctx); err != nil {
		return fmt.Errorf("refused, alias %s was not moved: %w", r.cfg.alias, err)
	}
	return r.move(ctx)
}

// target refuses an index that does not exist and returns the current alias.
func (r *reindexer) target(ctx context.Context) (esindex.Alias, error) {
	ctx, cancel := context.WithTimeout(ctx, aliasTimeout)
	defer cancel()
	if err := esindex.FindMember(ctx, r.es); err != nil {
		return nil, err
	}
	exists, err := esindex.Exists(ctx, r.es, r.cfg.index)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, fmt.Errorf("refused: index %s does not exist", r.cfg.index)
	}
	return esindex.GetAlias(ctx, r.es, r.cfg.alias)
}

func (r *reindexer) check(ctx context.Context) error {
	kafkaCtx, cancel := context.WithTimeout(ctx, kafkaTimeout)
	defer cancel()
	running, err := pipeline.IndexerRuns(kafkaCtx, r.kafka, r.cfg.group)
	if err != nil {
		return err
	}
	if !running {
		return fmt.Errorf("no indexer is running in consumer group %s, so index %s would go out of date", r.cfg.group, r.cfg.index)
	}

	db, err := r.connect(ctx)
	if err != nil {
		return err
	}
	defer db.Close(context.WithoutCancel(ctx))
	log.Printf("comparing index %s with Postgres", r.cfg.index)
	report, err := reconcile.Run(ctx, reconcile.Config{
		Index: r.cfg.index, Topic: r.cfg.topic, Group: r.cfg.group, Slot: r.cfg.slot,
		PageSize: reconcile.PageSize, SettleTimeout: r.cfg.settleTimeout,
	}, db, r.kafka, r.es)
	if err != nil {
		return fmt.Errorf("could not compare index %s with Postgres: %w", r.cfg.index, err)
	}
	report.Print(os.Stdout, false)
	if n := len(report.Remaining); n > 0 {
		return fmt.Errorf("%d documents of index %s differ from Postgres", n, r.cfg.index)
	}
	// An unsettled row changed during the check. A later event rewrites its
	// whole document, so it says nothing against the index.
	return nil
}

func (r *reindexer) move(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, aliasTimeout)
	defer cancel()
	if err := esindex.FindMember(ctx, r.es); err != nil {
		return err
	}
	// Searches must not go back in time, and must not start to fail.
	if err := esindex.Refresh(ctx, r.es, r.cfg.index); err != nil {
		return err
	}
	alias, err := esindex.GetAlias(ctx, r.es, r.cfg.alias)
	if err != nil {
		return err
	}
	var from []string
	for index := range alias {
		if index != r.cfg.index {
			from = append(from, index)
		}
	}
	slices.Sort(from)
	if err := esindex.MoveAlias(ctx, r.es, r.cfg.alias, from, r.cfg.index); err != nil {
		return err
	}
	alias, err = esindex.GetAlias(ctx, r.es, r.cfg.alias)
	if err != nil {
		return fmt.Errorf("alias %s was moved, but the result could not be verified: %w", r.cfg.alias, err)
	}
	if !alias.OnlyShows(r.cfg.index) {
		return fmt.Errorf("alias %s is not as expected after the move, something else changes it too: %v", r.cfg.alias, alias)
	}

	fmt.Printf("alias %s now points to %s", r.cfg.alias, r.cfg.index)
	if len(from) > 0 {
		fmt.Printf(" and no longer to %s", strings.Join(from, ", "))
	}
	fmt.Println()
	for _, old := range from {
		fmt.Printf("to go back, keep the indexer of %s running and run:\n  make reindex ARGS=\"switch %s\"\n",
			old, r.cfg.flags(old, pipeline.Group(old)))
	}
	return nil
}

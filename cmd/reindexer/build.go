package main

import (
	"context"
	"fmt"
	"log"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kadm"

	"elastic-proj/internal/cdc"
	"elastic-proj/internal/esbulk"
	"elastic-proj/internal/esindex"
	"elastic-proj/internal/pipeline"
	"elastic-proj/internal/products"
)

const (
	progressInterval = 10 * time.Second

	// sampleSize is how many rejected rows are listed.
	sampleSize = 10
)

// build creates the index, fixes where its consumer group starts and copies
// every row into it. It returns how many rows cannot be indexed.
//
// It can be stopped anywhere and run again from the start. The order is what
// makes that, and the result, correct:
//
//   - The end of the topic is read before the rows. A change before it was
//     committed before, so the rows show it. The group reads every later one.
//   - The index exists before the group has offsets, because the indexer takes
//     offsets without an index as a lost index.
//   - The group has offsets before the first row is written. Documents in an
//     index whose group has none therefore mean that the offsets were lost.
func (r *reindexer) build(ctx context.Context) (rejected int, err error) {
	db, err := r.connect(ctx)
	if err != nil {
		return 0, err
	}
	defer db.Close(context.WithoutCancel(ctx))

	if err := esindex.WaitReady(ctx, r.es); err != nil {
		return 0, err
	}
	alias, err := esindex.GetAlias(ctx, r.es, r.cfg.alias)
	if err != nil {
		return 0, err
	}
	if _, live := alias[r.cfg.index]; live {
		return 0, fmt.Errorf("refused: alias %s points to index %s, so searches use it now; build another index",
			r.cfg.alias, r.cfg.index)
	}
	exists, err := esindex.Exists(ctx, r.es, r.cfg.index)
	if err != nil {
		return 0, err
	}

	kafkaCtx, cancel := context.WithTimeout(ctx, kafkaTimeout)
	defer cancel()
	ends, err := pipeline.EndOffsets(kafkaCtx, r.kafka, r.cfg.topic)
	if err != nil {
		return 0, err
	}
	if !exists {
		created, err := esindex.Create(ctx, r.es, r.cfg.index, r.cfg.mapping)
		if err != nil {
			return 0, err
		}
		exists = !created
	}
	switch {
	case !exists:
		log.Printf("created index %s", r.cfg.index)
	case r.cfg.ownMapping:
		log.Printf("index %s already exists and keeps the mapping it was created with; -mapping is ignored", r.cfg.index)
	default:
		log.Printf("index %s already exists and keeps the mapping it was created with", r.cfg.index)
	}
	if err := r.startGroup(ctx, ends); err != nil {
		return 0, err
	}
	rejected, err = r.backfill(ctx, db)
	if err != nil {
		return 0, fmt.Errorf("the index is not complete, run the same command again: %w", err)
	}

	fmt.Printf(`next:
  1. run an indexer for the new index, if none is running, and leave the old one running:
       make index ARGS="%s"
  2. move the read alias:
       make reindex ARGS="switch %[1]s"
`, r.cfg.flags(r.cfg.index, r.cfg.group))
	return rejected, nil
}

// startGroup makes the index's consumer group start at ends, unless it already
// has a position. That one is never moved: the changes between it and ends may
// be missing from rows that an earlier build has written.
func (r *reindexer) startGroup(ctx context.Context, ends map[int32]int64) error {
	ctx, cancel := context.WithTimeout(ctx, kafkaTimeout)
	defer cancel()
	committed, err := pipeline.Committed(ctx, r.kafka, r.cfg.group, r.cfg.topic)
	if err != nil {
		return err
	}
	if len(committed) > 0 {
		log.Printf("consumer group %s keeps its offsets", r.cfg.group)
		return nil
	}
	running, err := pipeline.IndexerRuns(ctx, r.kafka, r.cfg.group)
	if err != nil {
		return err
	}
	if running {
		log.Printf("consumer group %s has a running indexer, which reads topic %s from the start", r.cfg.group, r.cfg.topic)
		return nil
	}
	empty, err := esindex.IsEmpty(ctx, r.es, r.cfg.index)
	if err != nil {
		return err
	}
	if !empty {
		return fmt.Errorf("refused: index %s holds documents, but consumer group %s has no offsets, "+
			"so changes to them may have been missed; delete the index or build another one", r.cfg.index, r.cfg.group)
	}

	offsets := kadm.Offsets{}
	for partition, end := range ends {
		offsets.AddOffset(r.cfg.topic, partition, end, -1)
	}
	// Kafka refuses this if an indexer has joined the group in the meantime.
	if err := pipeline.Failover(ctx, func() error { return r.kafka.CommitAllOffsets(ctx, r.cfg.group, offsets) }); err != nil {
		return fmt.Errorf("set the start of consumer group %s: %w", r.cfg.group, err)
	}
	log.Printf("consumer group %s starts at the current end of topic %s", r.cfg.group, r.cfg.topic)
	return nil
}

func (r *reindexer) backfill(ctx context.Context, db *pgx.Conn) (rejected int, err error) {
	var rows, indexed, superseded int
	var sample []string
	reject := func(id, reason string) {
		rejected++
		if len(sample) < sampleSize {
			sample = append(sample, id+": "+esbulk.Snippet([]byte(reason)))
		}
	}
	counts := func() string {
		return fmt.Sprintf("rows=%d indexed=%d superseded=%d rejected=%d", rows, indexed, superseded, rejected)
	}

	start := time.Now()
	lastProgress := start
	err = products.EachPage(ctx, db, r.cfg.pageSize, func(page []products.Row) error {
		var ops []esbulk.Op
		for _, row := range page {
			id := strconv.FormatInt(row.ID, 10)
			if row.Problem != nil {
				reject(id, row.Problem.Error())
				continue
			}
			ops = append(ops, esbulk.Op{ID: id, Version: cdc.SnapshotVersion, Source: row.Document})
		}
		results, err := r.es.Write(ctx, r.cfg.index, ops)
		if err != nil {
			return err
		}
		rows += len(page)
		for i, result := range results {
			switch result.Outcome {
			case esbulk.Indexed:
				indexed++
			case esbulk.Superseded:
				superseded++
			case esbulk.Rejected:
				reject(ops[i].ID, result.Reason)
			}
		}
		if time.Since(lastProgress) >= progressInterval {
			log.Print(counts())
			lastProgress = time.Now()
		}
		return nil
	})
	log.Printf("backfill stopped after %s", time.Since(start).Round(time.Millisecond))
	if err != nil {
		log.Print(counts())
		return rejected, err
	}
	fmt.Println("backfilled:", counts())
	if rejected > 0 {
		fmt.Println("these rows cannot be indexed:")
		for _, line := range sample {
			fmt.Println("  " + line)
		}
		if more := rejected - len(sample); more > 0 {
			fmt.Printf("  and %d more\n", more)
		}
	}
	return rejected, nil
}

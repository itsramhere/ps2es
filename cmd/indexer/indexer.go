package main

import (
	"context"
	"fmt"
	"log"
	"math/rand/v2"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"elastic-proj/internal/cdc"
	"elastic-proj/internal/esbulk"
	"elastic-proj/internal/pipeline"
	"elastic-proj/internal/products"
	"elastic-proj/internal/transform"
)

const progressInterval = 10 * time.Second

type stats struct {
	events, indexed, superseded, deadLettered int
}

func (s stats) String() string {
	return fmt.Sprintf("events=%d indexed=%d superseded=%d dead-lettered=%d",
		s.events, s.indexed, s.superseded, s.deadLettered)
}

type indexer struct {
	cfg     config
	events  *pipeline.Consumer
	db      products.DB
	es      *esbulk.Client
	metrics *metrics
	sampler *sampler
	stats   stats

	lastProgress time.Time
}

// process resolves every record, then commits. Each record ends up indexed,
// superseded by a newer version, or acknowledged by the dead-letter topic.
func (ix *indexer) process(ctx context.Context, records []*kgo.Record) error {
	started := time.Now()
	var ops []esbulk.Op
	var sources []*kgo.Record // sources[i] is the event behind ops[i]
	var commits []time.Time   // commits[i] is when Postgres committed it, if known
	var deadLetters []*kgo.Record
	reject := func(r *kgo.Record, reason string) {
		deadLetters = append(deadLetters, ix.events.DeadLetter(r, reason))
	}

	var changes []cdc.Change
	var changed []*kgo.Record // changed[i] is the event behind changes[i]
	for _, r := range records {
		change, ok, err := cdc.Parse(r.Key, r.Value)
		if err != nil {
			reject(r, err.Error())
		} else if ok { // not a tombstone
			changes = append(changes, change)
			changed = append(changed, r)
		}
	}
	details, err := ix.lookup(ctx, changes)
	if err != nil {
		return err
	}
	for i, change := range changes {
		op, err := toOp(change, details)
		if err != nil {
			reject(changed[i], err.Error())
			continue
		}
		ops = append(ops, op)
		sources = append(sources, changed[i])
		commits = append(commits, change.Committed)
	}

	results, err := ix.es.Write(ctx, ix.cfg.index, ops)
	if err != nil {
		return err
	}
	acknowledged := time.Now()
	var indexed, superseded int
	var candidates []sample
	for i, result := range results {
		switch result.Outcome {
		case esbulk.Indexed:
			indexed++
			if !commits[i].IsZero() {
				ix.metrics.indexedDelay.Observe(delay(commits[i], acknowledged))
				candidates = append(candidates, sample{ops[i].ID, ops[i].Version, commits[i]})
			}
		case esbulk.Superseded:
			superseded++
		case esbulk.Rejected:
			reject(sources[i], result.Reason)
		}
	}

	if len(candidates) > 0 {
		// Any one of them, because the last one has waited the least.
		ix.sampler.offer(candidates[rand.IntN(len(candidates))])
	}

	if err := ix.events.Finish(ctx, records, deadLetters); err != nil {
		return err
	}
	ix.stats.events += len(records)
	ix.stats.indexed += indexed
	ix.stats.superseded += superseded
	ix.stats.deadLettered += len(deadLetters)
	ix.metrics.indexed.Add(float64(indexed))
	ix.metrics.superseded.Add(float64(superseded))
	ix.metrics.deadLettered.Add(float64(len(deadLetters)))
	ix.metrics.batchDuration.Observe(time.Since(started).Seconds())
	if time.Since(ix.lastProgress) >= progressInterval {
		log.Print(ix.stats)
		ix.lastProgress = time.Now()
	}
	return nil
}

// lookup reads the categories and brands of the changed rows from Postgres. An
// event of a product promises that its document gets the details as they were
// when the event was made, or newer ones: fanout makes such events after a
// category or brand has changed. So this must come after the events were received,
// must not keep anything for the next batch, and must ask the primary.
func (ix *indexer) lookup(ctx context.Context, changes []cdc.Change) (products.Details, error) {
	var rows []cdc.Row
	for _, c := range changes {
		if c.Row != nil {
			rows = append(rows, *c.Row)
		}
	}
	var details products.Details
	if len(rows) == 0 {
		return details, nil
	}
	err := pipeline.RetryPostgres(ctx, func(ctx context.Context) (err error) {
		details, err = products.Lookup(ctx, ix.db, rows)
		return err
	})
	return details, err
}

// toOp turns a change into a versioned write. A delete is a write too:
// Elasticsearch soon forgets the version of a document that is really gone.
func toOp(c cdc.Change, details products.Details) (esbulk.Op, error) {
	op := esbulk.Op{ID: strconv.FormatInt(c.ID, 10), Version: c.Version}
	if c.Row == nil {
		op.Source = transform.Deleted(c.ID)
		return op, nil
	}
	var err error
	op.Source, err = details.Document(*c.Row)
	return op, err
}

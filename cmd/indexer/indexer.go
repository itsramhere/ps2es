package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"elastic-proj/internal/cdc"
	"elastic-proj/internal/esbulk"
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
	cfg   config
	kafka *kgo.Client
	es    *esbulk.Client
	stats stats
}

// run handles one batch at a time until ctx ends. Stopping in the middle of a
// batch is safe: its offsets are not committed, so it is read again.
func (ix *indexer) run(ctx context.Context) error {
	lastProgress := time.Now()
	for {
		fetches := ix.kafka.PollRecords(ctx, ix.cfg.batchRecords)
		if ctx.Err() != nil {
			return nil
		}
		for _, e := range fetches.Errors() {
			// The client rejoins the group by itself.
			if session, ok := errors.AsType[*kgo.ErrGroupSession](e.Err); ok {
				log.Print(session)
				continue
			}
			return fmt.Errorf("consume %s partition %d: %w", e.Topic, e.Partition, e.Err)
		}
		if err := ix.process(ctx, fetches.Records()); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		// Partitions may only move between batches.
		ix.kafka.AllowRebalance()

		if time.Since(lastProgress) >= progressInterval {
			log.Print(ix.stats)
			lastProgress = time.Now()
		}
	}
}

// process resolves every record, then commits. Each record ends up indexed,
// superseded by a newer version, or acknowledged by the dead-letter topic.
func (ix *indexer) process(ctx context.Context, records []*kgo.Record) error {
	if len(records) == 0 {
		return nil
	}
	var ops []esbulk.Op
	var sources []*kgo.Record // sources[i] is the event behind ops[i]
	var deadLetters []*kgo.Record
	reject := func(r *kgo.Record, reason string) {
		log.Printf("dead letter: partition %d offset %d: %s", r.Partition, r.Offset, reason)
		deadLetters = append(deadLetters, deadLetter(ix.cfg.dlq, r, reason))
	}

	for _, r := range records {
		change, ok, err := cdc.Parse(r.Key, r.Value)
		if err == nil && !ok {
			continue // a tombstone
		}
		var op esbulk.Op
		if err == nil {
			op, err = toOp(change)
		}
		if err != nil {
			reject(r, err.Error())
			continue
		}
		ops = append(ops, op)
		sources = append(sources, r)
	}

	results, err := ix.es.Write(ctx, ix.cfg.index, ops)
	if err != nil {
		return err
	}
	var indexed, superseded int
	for i, result := range results {
		switch result.Outcome {
		case esbulk.Indexed:
			indexed++
		case esbulk.Superseded:
			superseded++
		case esbulk.Rejected:
			reject(sources[i], result.Reason)
		}
	}

	if err := ix.kafka.ProduceSync(ctx, deadLetters...).FirstErr(); err != nil {
		return fmt.Errorf("write to dead-letter topic %s: %w", ix.cfg.dlq, err)
	}

	if err := ix.commit(ctx, records); err != nil {
		return err
	}
	ix.stats.events += len(records)
	ix.stats.indexed += indexed
	ix.stats.superseded += superseded
	ix.stats.deadLettered += len(deadLetters)
	return nil
}

// commit must only be called once every record is resolved.
func (ix *indexer) commit(ctx context.Context, records []*kgo.Record) error {
	err := ix.kafka.CommitRecords(ctx, records...)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, kerr.RebalanceInProgress),
		errors.Is(err, kerr.IllegalGeneration),
		errors.Is(err, kerr.UnknownMemberID):
		// A long retry outlasted the group's patience. Whoever owns the
		// partitions now reads these events again, which changes nothing.
		log.Printf("offsets not committed, events will be read again: %v", err)
		return nil
	default:
		return fmt.Errorf("commit offsets: %w", err)
	}
}

// toOp turns a change into a versioned write. A delete is a write too:
// Elasticsearch soon forgets the version of a document that is really gone.
func toOp(c cdc.Change) (esbulk.Op, error) {
	op := esbulk.Op{ID: strconv.FormatInt(c.ID, 10), Version: c.Version}
	if c.Row == nil {
		op.Source = transform.Deleted(c.ID)
		return op, nil
	}
	var err error
	op.Source, err = transform.Document(*c.Row)
	return op, err
}

// deadLetter copies an event that can never be indexed, with the reason and the
// place it came from.
func deadLetter(topic string, r *kgo.Record, reason string) *kgo.Record {
	const maxReason = 4096 // the reason may quote the event
	if len(reason) > maxReason {
		reason = reason[:maxReason]
	}
	return &kgo.Record{
		Topic: topic,
		Key:   r.Key,
		Value: r.Value,
		Headers: []kgo.RecordHeader{
			{Key: "error", Value: []byte(reason)},
			{Key: "topic", Value: []byte(r.Topic)},
			{Key: "partition", Value: strconv.AppendInt(nil, int64(r.Partition), 10)},
			{Key: "offset", Value: strconv.AppendInt(nil, r.Offset, 10)},
		},
	}
}

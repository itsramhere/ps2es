package main

import (
	"context"
	"fmt"
	"log"
	"math"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"golang.org/x/time/rate"

	"elastic-proj/internal/cdc"
	"elastic-proj/internal/pipeline"
	"elastic-proj/internal/products"
)

const (
	// batchRecords is the most events per batch. Several changes of one category
	// in a batch cost no more than one.
	batchRecords = 1000

	progressInterval = 10 * time.Second

	// slotPause is the time between two looks at a slot that has no room.
	slotPause = time.Second
)

type stats struct {
	events, passedOn, touched, deadLettered int
}

func (s stats) String() string {
	return fmt.Sprintf("events=%d passed-on=%d touched=%d dead-lettered=%d", s.events, s.passedOn, s.touched, s.deadLettered)
}

type fanout struct {
	cfg    config
	events *pipeline.Consumer
	db     products.DB
	pace   *rate.Limiter
	stats  stats
}

// change names a category or brand that was updated.
type change struct {
	reference int // index in products.References
	code      string
}

// process passes on every change in the records. Only updates count: a new
// category or brand has no products yet, and the foreign keys keep one that has
// from being deleted.
//
// It commits after each change, so that a crash repeats little and others can see
// the progress. All records before the next change are dealt with then: they are
// no updates, or updates of a category or brand that was passed on after this
// batch was received.
func (f *fanout) process(ctx context.Context, records []*kgo.Record) error {
	var deadLetters []*kgo.Record
	finish := func(done []*kgo.Record) error {
		if err := f.events.Finish(ctx, done, deadLetters); err != nil {
			return err
		}
		f.stats.events += len(done)
		f.stats.deadLettered += len(deadLetters)
		deadLetters = nil
		return nil
	}
	passedOn := map[change]bool{}
	first := 0 // of the records that are not committed
	for i, r := range records {
		code, updated, err := cdc.ParseReference(r.Key, r.Value)
		if err != nil {
			deadLetters = append(deadLetters, f.events.DeadLetter(r, err.Error()))
			continue
		}
		reference := slices.IndexFunc(products.References[:], func(ref products.Reference) bool { return ref.Topic == r.Topic })
		c := change{reference, code}
		if !updated || passedOn[c] {
			continue
		}
		if err := f.passOn(ctx, products.References[reference], code); err != nil {
			return err
		}
		passedOn[c] = true
		f.stats.passedOn++
		// Not before every touch is committed, or a crash would lose the rest.
		if err := finish(records[first : i+1]); err != nil {
			return err
		}
		first = i + 1
	}
	return finish(records[first:])
}

// passOn touches every product that refers to code. Products that start to refer
// to it meanwhile may be missed, but whatever changed them makes an event of its
// own, later than the change that is passed on here.
func (f *fanout) passOn(ctx context.Context, ref products.Reference, code string) error {
	started, touched := time.Now(), 0
	lastProgress := started
	for first := int64(math.MinInt64); ; {
		var ids []int64
		if err := pipeline.RetryPostgres(ctx, func(ctx context.Context) (err error) {
			ids, err = products.Using(ctx, f.db, ref, code, first, f.cfg.batchRows)
			return err
		}); err != nil {
			return err
		}
		if err := f.pace.WaitN(ctx, len(ids)); err != nil {
			return err
		}
		if err := f.awaitRoom(ctx); err != nil {
			return err
		}
		if err := f.touch(ctx, ref, code, ids); err != nil {
			return err
		}
		touched += len(ids)
		f.stats.touched += len(ids)
		if len(ids) < f.cfg.batchRows || ids[len(ids)-1] == math.MaxInt64 {
			break
		}
		first = ids[len(ids)-1] + 1
		if time.Since(lastProgress) >= progressInterval {
			log.Printf("%s %q: %d products so far", ref.Column, code, touched)
			lastProgress = time.Now()
		}
	}
	log.Printf("%s %q: %d products in %s", ref.Column, code, touched, time.Since(started).Round(time.Millisecond))
	return nil
}

// awaitRoom waits while Debezium is so far behind that more touches could make
// Postgres drop its replication slot, and with it changes that nobody has read.
// Half of the room is left to the application.
func (f *fanout) awaitRoom(ctx context.Context) error {
	for waited := false; ; waited = true {
		var room bool
		if err := pipeline.RetryPostgres(ctx, func(ctx context.Context) (err error) {
			room, err = pipeline.SlotHasRoom(ctx, f.db, f.cfg.slot)
			return err
		}); err != nil {
			return err
		}
		if room {
			if waited {
				log.Printf("going on: replication slot %s has room again", f.cfg.slot)
			}
			return nil
		}
		if !waited {
			log.Printf("paused: replication slot %s is lost, or over half of the log that Postgres may keep for it is in use; is Debezium running?", f.cfg.slot)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(slotPause):
		}
	}
}

// touch touches all of the products. Leaving out a locked one is not possible:
// its holder may roll back, and then nothing else makes an event.
func (f *fanout) touch(ctx context.Context, ref products.Reference, code string, ids []int64) error {
	var touched []int64
	if err := pipeline.RetryPostgres(ctx, func(ctx context.Context) (err error) {
		touched, err = products.Touch(ctx, f.db, ids)
		return err
	}); err != nil {
		return err
	}
	done := make(map[int64]bool, len(touched))
	for _, id := range touched {
		done[id] = true
	}
	for _, id := range ids {
		if done[id] {
			continue
		}
		if err := pipeline.RetryPostgres(ctx, func(ctx context.Context) error {
			return products.TouchLocked(ctx, f.db, ref, code, id)
		}); err != nil {
			return err
		}
	}
	return nil
}

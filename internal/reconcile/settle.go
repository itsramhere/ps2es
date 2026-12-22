package reconcile

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"elastic-proj/internal/pipeline"
)

const pollInterval = 100 * time.Millisecond

// settle waits until every change committed before the log position target is in
// the index or in the dead-letter topic. It fails when that stops getting
// closer, because the reason for a difference cannot be known then.
func (r *reconciler) settle(ctx context.Context, target int64) error {
	if err := r.awaitDebezium(ctx, target); err != nil {
		return err
	}
	return r.awaitIndexer(ctx)
}

// awaitDebezium waits until Debezium has handed every change before target to
// Kafka. The slot's confirmed position proves it, but moves only after an event
// from this table and then only every few seconds. So it is also enough that
// Postgres has sent everything before target and that nothing has arrived in
// Kafka for the grace period: what Debezium still held would have.
func (r *reconciler) awaitDebezium(ctx context.Context, target int64) error {
	var quietSince time.Time
	var lastEnds int64
	return r.await(ctx, func(ctx context.Context) (state, error) {
		active, sent, confirmed, err := r.slotPosition(ctx)
		if err != nil {
			return state{}, err
		}
		ends, err := r.endOffsets(ctx)
		if err != nil {
			return state{}, err
		}
		total := int64(0)
		for _, end := range ends {
			total += end
		}
		if sent < target || quietSince.IsZero() || total != lastEnds {
			quietSince, lastEnds = time.Now(), total
		}
		return state{
			done:     confirmed >= target || sent >= target && time.Since(quietSince) >= r.cfg.Grace,
			progress: min(sent, target) + min(confirmed, target),
			waiting: fmt.Sprintf("Debezium to deliver the changes before log position %d (replication slot %s: active=%t sent=%d confirmed=%d); is the connector running?",
				target, r.cfg.Slot, active, sent, confirmed),
		}, nil
	})
}

// awaitIndexer waits until the consumer group has committed everything that is
// in the topic now.
func (r *reconciler) awaitIndexer(ctx context.Context) error {
	callCtx, cancel := context.WithTimeout(ctx, r.cfg.SettleTimeout)
	defer cancel()
	ends, err := r.endOffsets(callCtx)
	if err != nil {
		return err
	}
	return r.await(ctx, func(ctx context.Context) (state, error) {
		committed, err := pipeline.Committed(ctx, r.kafka, r.cfg.Group, r.cfg.Topic)
		if err != nil {
			return state{}, err
		}
		var done, left int64
		for partition, end := range ends {
			at := min(committed[partition], end)
			done += at
			left += end - at
		}
		return state{
			done:     left == 0,
			progress: done,
			waiting: fmt.Sprintf("consumer group %s to index %d more events of topic %s; is the indexer running?",
				r.cfg.Group, left, r.cfg.Topic),
		}, nil
	})
}

type state struct {
	done     bool
	progress int64
	waiting  string // for what
}

// await polls until check is done, and gives up once its progress has stood
// still for the settle timeout.
func (r *reconciler) await(ctx context.Context, check func(context.Context) (state, error)) error {
	last := int64(-1)
	var lastProgress time.Time
	for {
		callCtx, cancel := context.WithTimeout(ctx, r.cfg.SettleTimeout)
		s, err := check(callCtx)
		cancel()
		if err != nil || s.done {
			return err
		}
		if s.progress != last {
			last, lastProgress = s.progress, time.Now()
		}
		if time.Since(lastProgress) >= r.cfg.SettleTimeout {
			return fmt.Errorf("no progress for %s while waiting for %s", r.cfg.SettleTimeout, s.waiting)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollInterval):
		}
	}
}

// slotPosition returns how far Postgres has sent the log to Debezium, 0 if it
// is not connected, and how far Debezium has confirmed it.
func (r *reconciler) slotPosition(ctx context.Context) (active bool, sent, confirmed int64, err error) {
	err = r.db.QueryRow(ctx, `
		SELECT s.active,
		       coalesce((w.sent_lsn - '0/0')::bigint, 0),
		       coalesce((s.confirmed_flush_lsn - '0/0')::bigint, 0)
		FROM pg_replication_slots s LEFT JOIN pg_stat_replication w ON w.pid = s.active_pid
		WHERE s.slot_name = $1`, r.cfg.Slot).Scan(&active, &sent, &confirmed)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, 0, 0, fmt.Errorf("replication slot %s does not exist", r.cfg.Slot)
	}
	if err != nil {
		return false, 0, 0, fmt.Errorf("read replication slot %s: %w", r.cfg.Slot, err)
	}
	return active, sent, confirmed, nil
}

func (r *reconciler) endOffsets(ctx context.Context) (map[int32]int64, error) {
	listed, err := r.kafka.ListEndOffsets(ctx, r.cfg.Topic)
	if err == nil {
		err = listed.Error()
	}
	if err != nil {
		return nil, fmt.Errorf("read end offsets of topic %s: %w", r.cfg.Topic, err)
	}
	ends := map[int32]int64{}
	for partition, o := range listed[r.cfg.Topic] {
		ends[partition] = o.Offset
	}
	return ends, nil
}

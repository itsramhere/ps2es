package reconcile

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"elastic-proj/internal/pipeline"
	"elastic-proj/internal/products"
)

const pollInterval = 100 * time.Millisecond

// settle waits until every change committed before the log position target is in
// the index or in the dead-letter topic. It fails when that stops getting
// closer, because the reason for a difference cannot be known then.
//
// A change of a category or brand reaches the index only through the touches of
// its products, which fanout may commit later than target. Without waiting for
// fanout, a product that it has not touched yet would look like a real difference.
// The touches then take the same way as any change of a product. The position for
// the second wait is read after fanout is done, and is therefore behind them all.
// Without that wait their products would count as changed meanwhile, and would need
// another round.
func (r *reconciler) settle(ctx context.Context, target int64) error {
	if err := r.awaitDebezium(ctx, target); err != nil {
		return err
	}
	var references []string
	for _, ref := range products.References {
		references = append(references, ref.Topic)
	}
	if err := r.awaitGroup(ctx, pipeline.FanoutGroup, references,
		"pass on %d more changes of categories and brands; is fanout running? A large category can take longer than the settle timeout"); err != nil {
		return err
	}
	touched, err := r.logPosition(ctx)
	if err != nil {
		return err
	}
	if err := r.awaitDebezium(ctx, touched); err != nil {
		return err
	}
	return r.awaitGroup(ctx, r.cfg.Group, []string{r.cfg.Topic},
		"index %d more events of topic "+r.cfg.Topic+"; is the indexer running?")
}

// awaitDebezium waits until Debezium has handed every change before target to
// Kafka. The slot's confirmed position proves it, but on a quiet table it moves
// only after a heartbeat, every few seconds. So it is also enough that Postgres
// has sent everything before target and that nothing has arrived in the change
// topics for the grace period: what Debezium still held would have. Heartbeats go
// to another topic and do not count.
func (r *reconciler) awaitDebezium(ctx context.Context, target int64) error {
	topics := []string{r.cfg.Topic}
	for _, ref := range products.References {
		topics = append(topics, ref.Topic)
	}
	var quietSince time.Time
	var lastEnds int64
	return r.await(ctx, func(ctx context.Context) (state, error) {
		slot, err := r.slotPosition(ctx)
		if err != nil {
			return state{}, err
		}
		total := int64(0)
		for _, topic := range topics {
			ends, err := pipeline.EndOffsets(ctx, r.kafka, topic)
			if err != nil {
				return state{}, err
			}
			for _, end := range ends {
				total += end
			}
		}
		if slot.sent < target || quietSince.IsZero() || total != lastEnds {
			quietSince, lastEnds = time.Now(), total
		}
		return state{
			done:     slot.confirmed >= target || slot.sent >= target && time.Since(quietSince) >= r.cfg.Grace,
			progress: min(slot.sent, target) + min(slot.confirmed, target),
			waiting: fmt.Sprintf("Debezium to deliver the changes before log position %d (replication slot %s: active=%t sent=%d confirmed=%d); is the connector running?",
				target, r.cfg.Slot, slot.active, slot.sent, slot.confirmed),
		}, nil
	})
}

// awaitGroup waits until the consumer group has committed everything that is in
// the topics now. what says for what, with the number of events that are left.
func (r *reconciler) awaitGroup(ctx context.Context, group string, topics []string, what string) error {
	callCtx, cancel := context.WithTimeout(ctx, r.cfg.SettleTimeout)
	defer cancel()
	ends := map[string]map[int32]int64{}
	for _, topic := range topics {
		var err error
		if ends[topic], err = pipeline.EndOffsets(callCtx, r.kafka, topic); err != nil {
			return err
		}
	}
	return r.await(ctx, func(ctx context.Context) (state, error) {
		var done, left int64
		for _, topic := range topics {
			committed, err := pipeline.Committed(ctx, r.kafka, group, topic)
			if err != nil {
				return state{}, err
			}
			for partition, end := range ends[topic] {
				at := min(committed[partition], end)
				done += at
				left += end - at
			}
		}
		return state{
			done:     left == 0,
			progress: done,
			waiting:  "consumer group " + group + " to " + fmt.Sprintf(what, left),
		}, nil
	})
}

// awaitRoom waits while Debezium is so far behind that more touches could make
// Postgres drop its replication slot. Only log that Postgres may drop counts as
// progress. While one transaction stays open there is none, even if Debezium
// confirms the changes of others.
func (r *reconciler) awaitRoom(ctx context.Context) error {
	return r.await(ctx, func(ctx context.Context) (state, error) {
		room, err := pipeline.SlotHasRoom(ctx, r.db, r.cfg.Slot)
		if err != nil || room {
			return state{done: room}, err
		}
		slot, err := r.slotPosition(ctx)
		if err != nil {
			return state{}, err
		}
		return state{
			progress: slot.restart,
			waiting: fmt.Sprintf("room in replication slot %s, which is lost or uses over half of the log that Postgres may keep for it (active=%t); is the connector running, or a transaction open for long?",
				r.cfg.Slot, slot.active),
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

// slotPosition holds log positions, 0 where there is none.
type slotPosition struct {
	active    bool
	sent      int64 // how far Postgres has sent the log to Debezium
	confirmed int64 // how far Debezium has confirmed it
	restart   int64 // from where on Postgres keeps it
}

func (r *reconciler) slotPosition(ctx context.Context) (slotPosition, error) {
	var slot slotPosition
	err := r.db.QueryRow(ctx, `
		SELECT s.active,
		       coalesce((w.sent_lsn - '0/0')::bigint, 0),
		       coalesce((s.confirmed_flush_lsn - '0/0')::bigint, 0),
		       coalesce((s.restart_lsn - '0/0')::bigint, 0)
		FROM pg_replication_slots s LEFT JOIN pg_stat_replication w ON w.pid = s.active_pid
		WHERE s.slot_name = $1`, r.cfg.Slot).Scan(&slot.active, &slot.sent, &slot.confirmed, &slot.restart)
	if errors.Is(err, pgx.ErrNoRows) {
		return slot, fmt.Errorf("replication slot %s does not exist", r.cfg.Slot)
	}
	if err != nil {
		return slot, fmt.Errorf("read replication slot %s: %w", r.cfg.Slot, err)
	}
	return slot, nil
}

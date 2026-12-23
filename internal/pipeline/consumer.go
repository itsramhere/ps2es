package pipeline

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	// The partitions of a crashed consumer move to another one after this long.
	sessionTimeout = 10 * time.Second

	// A dead letter is a whole event plus headers, so it can be a little larger
	// than the largest event. The dead-letter topic accepts the same size.
	maxDeadLetterBytes = 2 << 20

	commitPause = time.Second

	// A broker that has just started may not know its topics yet. After this many
	// commits in a row it does not know the topic because somebody deleted it.
	unknownTopicLimit = 60
)

// Consumer reads change events as a member of a consumer group, one batch at a
// time. It commits their offsets and writes the dead letters.
type Consumer struct {
	kafka *kgo.Client
	dlq   string
}

// NewConsumer does not connect yet. The caller must have used the same connection
// settings just before.
func NewConsumer(brokers []string, group, dlq string, topics []string, options ...kgo.Opt) (*Consumer, error) {
	client, err := kgo.NewClient(append([]kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topics...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.SessionTimeout(sessionTimeout),
		// These settings have just worked, so a broker that hangs up at once is
		// going down or coming up, and does not refuse the client.
		kgo.AlwaysRetryEOF(),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchMaxBytes(maxDeadLetterBytes),
	}, options...)...)
	if err != nil {
		return nil, fmt.Errorf("kafka client: %w", err)
	}
	return &Consumer{client, dlq}, nil
}

func (c *Consumer) Close() { c.kafka.CloseAllowingRebalance() }

// Run gives one batch at a time to process until ctx ends or process fails.
// Stopping in the middle of a batch is safe: its offsets are not committed, so it
// is read again.
func (c *Consumer) Run(ctx context.Context, maxRecords int, process func(context.Context, []*kgo.Record) error) error {
	for {
		fetches := c.kafka.PollRecords(ctx, maxRecords)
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
		if records := fetches.Records(); len(records) > 0 {
			if err := process(ctx, records); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
		}
		// Partitions may only move between batches.
		c.kafka.AllowRebalance()
	}
}

// DeadLetter copies an event that can never be handled, with the reason and the
// place it came from.
func (c *Consumer) DeadLetter(r *kgo.Record, reason string) *kgo.Record {
	log.Printf("dead letter: topic %s partition %d offset %d: %s", r.Topic, r.Partition, r.Offset, reason)
	const maxReason = 4096 // the reason may quote the event
	if len(reason) > maxReason {
		reason = reason[:maxReason]
	}
	return &kgo.Record{
		Topic: c.dlq,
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

// Finish writes the dead letters among the records and then commits the offsets.
// It must only be called once every other record is dealt with, and all records of
// their partitions before them.
func (c *Consumer) Finish(ctx context.Context, records, deadLetters []*kgo.Record) error {
	if err := c.kafka.ProduceSync(ctx, deadLetters...).FirstErr(); err != nil {
		return fmt.Errorf("write to dead-letter topic %s: %w", c.dlq, err)
	}
	return c.commit(ctx, records)
}

// commit waits for an absent broker until ctx ends: the work is done, and giving
// up would only repeat it. It does give up on a topic that stays unknown.
func (c *Consumer) commit(ctx context.Context, records []*kgo.Record) error {
	for unknown := 0; ; {
		err := c.kafka.CommitRecords(ctx, records...)
		switch {
		case err == nil:
			return nil
		case ctx.Err() != nil:
			return ctx.Err()
		case errors.Is(err, kerr.RebalanceInProgress),
			errors.Is(err, kerr.IllegalGeneration),
			errors.Is(err, kerr.UnknownMemberID):
			// A long retry outlasted the group's patience. Whoever owns the
			// partitions now reads these events again, which changes nothing.
			log.Printf("offsets not committed, events will be read again: %v", err)
			return nil
		case errors.Is(err, kerr.UnknownTopicOrPartition), errors.Is(err, kerr.UnknownTopicID):
			unknown++
		default:
			unknown = 0
		}
		if refused(err) || unknown == unknownTopicLimit {
			return fmt.Errorf("commit offsets: %w", err)
		}
		log.Printf("offsets not committed, trying again: %v", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(commitPause):
		}
	}
}

// refused reports whether a broker answered with an error that no retry can
// change. Anything else means that there was no usable answer.
func refused(err error) bool {
	answer, ok := errors.AsType[*kerr.Error](err)
	return ok && !answer.Retriable
}

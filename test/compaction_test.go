//go:build integration

package test

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// TestIndexFillsFromCompactedTopic takes the clean-up policy of the real change topics and
// shortens its times. An index that is filled after the clean-up must be the same as one that
// saw every event.
func TestIndexFillsFromCompactedTopic(t *testing.T) {
	t.Parallel()
	config := map[string]*string{
		"min.cleanable.dirty.ratio": kadm.StringPtr("0"),
		"min.compaction.lag.ms":     kadm.StringPtr("0"),
		"segment.ms":                kadm.StringPtr("100"),
	}
	described, err := admin.DescribeTopicConfigs(t.Context(), topic, categoryTopic, brandTopic, topic+".dlq")
	must(t, err)
	for _, c := range described {
		must(t, c.Err)
		got := map[string]string{}
		for _, entry := range c.Configs {
			got[entry.Key] = entry.MaybeValue()
		}
		if c.Name == topic+".dlq" {
			if got["cleanup.policy"] != "delete" || got["retention.ms"] != "2592000000" {
				t.Errorf("%s has cleanup.policy=%s retention.ms=%s, want delete after 30 days", c.Name, got["cleanup.policy"], got["retention.ms"])
			}
			continue
		}
		if got["cleanup.policy"] != "compact" || got["min.compaction.lag.ms"] != "86400000" || got["segment.ms"] != "86400000" {
			t.Errorf("%s has cleanup.policy=%s min.compaction.lag.ms=%s segment.ms=%s, want compact and a day each",
				c.Name, got["cleanup.policy"], got["min.compaction.lag.ms"], got["segment.ms"])
		}
		config["cleanup.policy"] = kadm.StringPtr(got["cleanup.policy"])
	}

	name := newTopic(t, 2, nil)
	var changes []kadm.AlterConfig
	for key, value := range config {
		changes = append(changes, kadm.AlterConfig{Name: key, Value: value})
	}
	altered, err := admin.AlterTopicConfigs(t.Context(), changes, name)
	must(t, err)
	must(t, altered[0].Err)

	before := newTarget(t, name)
	all := start(t, before)
	const rows, rounds = 20, 30
	for round := range int64(rounds) {
		var records []*kgo.Record
		for id := range int64(rows) {
			row := productRow(id, fmt.Sprintf("version %d", round))
			if id%4 == 0 && round >= rounds-2 { // deleted, and half of these inserted again
				if row = nil; id%8 == 0 && round == rounds-1 {
					row = productRow(id, "again")
				}
			}
			e := event(name, id, 100+round*rows+id, row)
			e.Partition = int32(id % 2)
			records = append(records, e)
		}
		send(t, records...)
		time.Sleep(110 * time.Millisecond) // so that the next round begins a new file
	}
	waitDrained(t, before)

	var left int
	within(t, 2*time.Minute, "Kafka removes old events", func() error {
		if left = countToEnd(t, name); left > rows*rounds/5 {
			return fmt.Errorf("%d events left", left)
		}
		return nil
	})
	t.Logf("%d of %d events are left", left, rows*rounds)

	after := newTarget(t, name)
	rest := start(t, after)
	waitDrained(t, after)
	if counts := rest.stop(); counts["events"] >= rows*rounds {
		t.Errorf("the second indexer read %d events, as many as were sent", counts["events"])
	}
	all.stop()
	want, got := documents(t, before.index), documents(t, after.index)
	for _, docs := range []map[int64]document{want, got} {
		for id, doc := range docs {
			doc.SeqNo = 0 // it counts the writes to the index
			docs[id] = doc
		}
	}
	if len(want) != rows || !reflect.DeepEqual(got, want) {
		t.Errorf("after the clean-up:\n%v\nfrom all events:\n%v", got, want)
	}
}

// countToEnd reads a topic up to the last event of every partition, which Kafka never
// removes, and returns how many events it holds.
func countToEnd(t *testing.T, topic string) int {
	t.Helper()
	ends, err := admin.ListEndOffsets(t.Context(), topic)
	must(t, err)
	must(t, ends.Error())
	open := map[int32]bool{}
	ends.Each(func(o kadm.ListedOffset) { open[o.Partition] = o.Offset > 0 })
	consumer, err := newClient(brokers, kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	must(t, err)
	defer consumer.Close()
	ctx, cancel := context.WithTimeout(t.Context(), patience)
	defer cancel()
	count := 0
	for open[0] || open[1] {
		fetches := consumer.PollFetches(ctx)
		must(t, fetches.Err())
		fetches.EachRecord(func(r *kgo.Record) {
			count++
			if r.Offset == ends[topic][r.Partition].Offset-1 {
				open[r.Partition] = false
			}
		})
	}
	return count
}

// Package pipeline holds what the pipeline's programs must agree on: default
// names and addresses, how a consumer group reads and how far it has read, and
// what to do while Postgres is away.
package pipeline

import (
	"context"
	"errors"
	"fmt"
	"net/url"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"

	"elastic-proj/internal/esbulk"
)

// Defaults for the local stack.
const (
	DatabaseURL      = "postgres://postgres:postgres@127.0.0.1:5432/catalog?sslmode=disable"
	Brokers          = "localhost:9092"
	ElasticsearchURL = "http://127.0.0.1:9200"
	Topic            = "cdc.public.products"
	DeadLetterTopic  = Topic + ".dlq"
	Index            = "products_v1"
	Alias            = "products_read"
	Slot             = "debezium_products"

	// FanoutGroup is the consumer group of the fanout program. There is one for
	// each database, whatever the number of indices.
	FanoutGroup = "fanout"
)

// Group is the default consumer group of an index. Each index has its own, so
// that each has its own offsets.
func Group(index string) string { return "indexer-" + index }

// Env returns a lookup of environment variables that falls back to a default
// when a variable is empty.
func Env(getenv func(string) string) func(name, fallback string) string {
	return func(name, fallback string) string {
		if v := getenv(name); v != "" {
			return v
		}
		return fallback
	}
}

// CheckElasticsearchURLs refuses a list that holds a URL no request could use.
func CheckElasticsearchURLs(urls string) error {
	for _, raw := range esbulk.Nodes(urls) {
		u, err := url.Parse(raw)
		if err != nil {
			return fmt.Errorf("elasticsearch: %w", err)
		}
		if u.Scheme != "http" && u.Scheme != "https" || u.Host == "" {
			return fmt.Errorf("elasticsearch: %q is not an http or https URL", raw)
		}
	}
	return nil
}

// CheckTopics fails if a topic is missing. The broker does not create topics,
// and a consumer of a missing topic would wait silently.
func CheckTopics(ctx context.Context, admin *kadm.Client, topics ...string) error {
	found, err := admin.ListTopics(ctx, topics...)
	if err != nil {
		return fmt.Errorf("list topics: %w", err)
	}
	for _, topic := range topics {
		if err := found[topic].Err; err != nil || !found.Has(topic) {
			return fmt.Errorf("topic %s is not available (has 'make up' run?): %v", topic, err)
		}
	}
	return nil
}

// Committed returns the group's committed offset in each partition of topic. A
// partition without one is absent.
func Committed(ctx context.Context, admin *kadm.Client, group, topic string) (map[int32]int64, error) {
	var offsets kadm.OffsetResponses
	err := Failover(ctx, func() (err error) {
		if offsets, err = admin.FetchOffsets(ctx, group); err == nil {
			err = offsets.Error()
		}
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("read offsets of group %s: %w", group, err)
	}
	committed := map[int32]int64{}
	for partition, o := range offsets[topic] {
		if o.At >= 0 {
			committed[partition] = o.At
		}
	}
	return committed, nil
}

// EndOffsets returns the offset after the last event in each partition of topic.
func EndOffsets(ctx context.Context, admin *kadm.Client, topic string) (map[int32]int64, error) {
	var listed kadm.ListedOffsets
	err := Failover(ctx, func() (err error) {
		if listed, err = admin.ListEndOffsets(ctx, topic); err == nil {
			err = listed.Error()
		}
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("read end offsets of topic %s: %w", topic, err)
	}
	ends := map[int32]int64{}
	for partition, o := range listed[topic] {
		ends[partition] = o.Offset
	}
	return ends, nil
}

// IndexerRuns reports whether the group has a member. A group that nothing has
// used yet does not exist in Kafka, and so has none.
func IndexerRuns(ctx context.Context, admin *kadm.Client, group string) (bool, error) {
	var groups kadm.DescribedGroups
	err := Failover(ctx, func() (err error) {
		if groups, err = admin.DescribeGroups(ctx, group); err == nil {
			err = groups.Error()
		}
		return err
	})
	if errors.Is(err, kerr.GroupIDNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("describe consumer group %s: %w", group, err)
	}
	return len(groups[group].Members) > 0, nil
}

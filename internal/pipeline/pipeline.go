// Package pipeline holds what the pipeline's programs must agree on: default
// names and addresses, and how far the indexer has read.
package pipeline

import (
	"context"
	"errors"
	"fmt"
	"net/url"

	"github.com/twmb/franz-go/pkg/kadm"
)

// Defaults for the local stack.
const (
	DatabaseURL      = "postgres://postgres:postgres@127.0.0.1:5432/catalog?sslmode=disable"
	Brokers          = "localhost:9092"
	ElasticsearchURL = "http://127.0.0.1:9200"
	Topic            = "cdc.public.products"
	Index            = "products_v1"
	Slot             = "debezium_products"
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

// CheckElasticsearchURL refuses a URL that no request could use.
func CheckElasticsearchURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("elasticsearch: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" || u.Host == "" {
		return errors.New("elasticsearch must be an http or https URL")
	}
	return nil
}

// Committed returns the group's committed offset in each partition of topic. A
// partition without one is absent.
func Committed(ctx context.Context, admin *kadm.Client, group, topic string) (map[int32]int64, error) {
	offsets, err := admin.FetchOffsets(ctx, group)
	if err == nil {
		err = offsets.Error()
	}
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

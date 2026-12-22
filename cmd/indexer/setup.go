package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strings"

	"github.com/twmb/franz-go/pkg/kadm"

	"elastic-proj/internal/esbulk"
	"elastic-proj/internal/transform"
)

// checkTopics fails if a topic is missing. The broker does not create topics,
// and a consumer of a missing topic would wait silently.
func checkTopics(ctx context.Context, admin *kadm.Client, topics ...string) error {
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

// hasCommitted reports whether the group has already consumed part of the topic.
func hasCommitted(ctx context.Context, admin *kadm.Client, group, topic string) (bool, error) {
	offsets, err := admin.FetchOffsets(ctx, group)
	if err == nil {
		err = offsets.Error()
	}
	if err != nil {
		return false, fmt.Errorf("read offsets of group %s: %w", group, err)
	}
	for _, o := range offsets[topic] {
		if o.At > 0 {
			return true, nil
		}
	}
	return false, nil
}

// ensureIndex creates the index and the alias if they are absent. It is safe to
// run in several processes at once.
//
// committed must have been read before this call. Another process creates the
// index before it commits anything, so offsets without an index then always mean
// that the index was removed.
func ensureIndex(ctx context.Context, es *esbulk.Client, index, alias, group string, committed bool) error {
	// A starting cluster reports every index as missing until it has loaded its
	// state. The status is red until then, and this request is retried.
	if status, body, err := es.Do(ctx, http.MethodGet, "/_cluster/health?wait_for_status=yellow&timeout=10s", nil); err != nil {
		return err
	} else if status != http.StatusOK {
		return fmt.Errorf("cluster health: status %d: %s", status, esbulk.Snippet(body))
	}

	exists, err := present(ctx, es, "/"+index)
	if err != nil {
		return err
	}
	if !exists {
		if committed {
			return fmt.Errorf("index %s is missing but group %s has already consumed events: "+
				"continuing would leave the index permanently incomplete. "+
				"To rebuild it from the start of the topic, delete the consumer group first", index, group)
		}
		status, body, err := es.Do(ctx, http.MethodPut, "/"+index, transform.Index)
		if err != nil {
			return err
		}
		switch {
		case status == http.StatusOK:
			log.Printf("created index %s", index)
		case strings.Contains(string(body), "resource_already_exists_exception"):
			// Another indexer was faster.
		default:
			return fmt.Errorf("create index %s: status %d: %s", index, status, esbulk.Snippet(body))
		}
	}

	// An existing alias is left alone: it may point to another index on purpose.
	exists, err = present(ctx, es, "/_alias/"+alias)
	if err != nil || exists {
		return err
	}
	body, err := json.Marshal(map[string]any{
		"actions": []any{map[string]any{
			"add": map[string]any{
				"index": index,
				"alias": alias,
				"filter": map[string]any{
					"bool": map[string]any{"must_not": map[string]any{"term": map[string]any{"deleted": true}}},
				},
			},
		}},
	})
	if err != nil {
		return err
	}
	status, response, err := es.Do(ctx, http.MethodPost, "/_aliases", body)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("create alias %s: status %d: %s", alias, status, esbulk.Snippet(response))
	}
	log.Printf("created alias %s for index %s", alias, index)
	return nil
}

func present(ctx context.Context, es *esbulk.Client, path string) (bool, error) {
	status, _, err := es.Do(ctx, http.MethodHead, path, nil)
	switch {
	case err != nil:
		return false, err
	case status == http.StatusOK:
		return true, nil
	case status == http.StatusNotFound:
		return false, nil
	default:
		return false, fmt.Errorf("HEAD %s: status %d", path, status)
	}
}

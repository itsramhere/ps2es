package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"strings"

	"github.com/twmb/franz-go/pkg/kadm"

	"elastic-proj/internal/esbulk"
	"elastic-proj/internal/esindex"
	"elastic-proj/internal/pipeline"
	"elastic-proj/internal/transform"
)

// hasCommitted reports whether the group has already consumed part of the topic.
func hasCommitted(ctx context.Context, admin *kadm.Client, group, topic string) (bool, error) {
	committed, err := pipeline.Committed(ctx, admin, group, topic)
	if err != nil {
		return false, err
	}
	for _, offset := range committed {
		if offset > 0 {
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
	if err := esindex.WaitReady(ctx, es); err != nil {
		return err
	}
	exists, err := present(ctx, es, "/"+index)
	if err != nil {
		return err
	}
	if exists {
		missing, err := esindex.MissingFields(ctx, es, index, transform.Index)
		if err != nil {
			return err
		}
		if len(missing) > 0 {
			return fmt.Errorf("index %s was made for an older version of the documents, its mapping has no %s: "+
				"build another index with the reindexer and move the alias to it", index, strings.Join(missing, ", "))
		}
	} else {
		if committed {
			return fmt.Errorf("index %s is missing but group %s has already consumed events: "+
				"continuing would leave the index permanently incomplete. "+
				"To rebuild it from the start of the topic, delete the consumer group first", index, group)
		}
		created, err := esindex.Create(ctx, es, index, transform.Index)
		if err != nil {
			return err
		}
		if created {
			log.Printf("created index %s", index)
		}
	}

	// An existing alias is left alone: it may point to another index on purpose.
	exists, err = present(ctx, es, "/_alias/"+alias)
	if err != nil || exists {
		return err
	}
	if err := esindex.MoveAlias(ctx, es, alias, nil, index); err != nil {
		return err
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

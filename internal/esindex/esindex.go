// Package esindex creates product indices and moves the read alias between them.
package esindex

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"time"

	"elastic-proj/internal/esbulk"
)

// WaitReady waits until the cluster has loaded its state. Until then, a starting
// cluster reports every index as missing. Its status is also red until then, and
// this request is retried.
func WaitReady(ctx context.Context, es *esbulk.Client) error {
	status, body, err := es.Do(ctx, http.MethodGet, "/_cluster/health?wait_for_status=yellow&timeout=10s", nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("cluster health: status %d: %s", status, esbulk.Snippet(body))
	}
	return nil
}

// FindMember makes es talk to a node that is in touch with the master. Another one, cut
// off from the rest of the cluster, would still answer reads from its outdated copy.
func FindMember(ctx context.Context, es *esbulk.Client) error {
	// The master answers this. A node that has none refuses, which is retried elsewhere.
	status, body, err := es.Do(ctx, http.MethodGet, "/_cluster/health?master_timeout=5s", nil)
	if err == nil && status != http.StatusOK {
		err = fmt.Errorf("status %d: %s", status, esbulk.Snippet(body))
	}
	if err != nil {
		return fmt.Errorf("cluster health: %w", err)
	}
	return nil
}

// Exists reports whether the index exists. A name that stands for other indices
// is an error, because writing to it would reach those.
func Exists(ctx context.Context, es *esbulk.Client, index string) (bool, error) {
	var found map[string]any
	if exists, err := get(ctx, es, "/"+index+"/_alias", &found); err != nil || !exists {
		return false, err
	}
	if _, ok := found[index]; !ok || len(found) != 1 {
		return false, fmt.Errorf("%s is an alias or a pattern, not the name of an index", index)
	}
	return true, nil
}

// copiesLimit bounds the wait for the replicas of a new index.
const copiesLimit = 30 * time.Second

// Create creates the index from body and waits until all copies of it are in use.
// created is false if it already exists, for example because another process was
// faster.
//
// Elasticsearch answers as soon as the first copy exists. Whatever was written before
// the second one does would be lost with a single node, and committed offsets would
// keep the events from being read again.
func Create(ctx context.Context, es *esbulk.Client, index string, body []byte) (created bool, err error) {
	status, response, err := es.Do(ctx, http.MethodPut, "/"+index, body)
	switch {
	case err != nil:
		return false, err
	case status == http.StatusOK:
		created = true
	case strings.Contains(string(response), "resource_already_exists_exception"):
	default:
		return false, fmt.Errorf("create index %s: status %d: %s", index, status, esbulk.Snippet(response))
	}
	return created, awaitCopies(ctx, es, index, copiesLimit)
}

// awaitCopies goes on after the limit: with too few nodes there is no place for a copy.
func awaitCopies(ctx context.Context, es *esbulk.Client, index string, limit time.Duration) error {
	for deadline := time.Now().Add(limit); ; {
		var health struct {
			Status string `json:"status"`
			Nodes  int    `json:"number_of_data_nodes"`
		}
		exists, err := get(ctx, es, "/_cluster/health/"+index, &health)
		switch {
		case err != nil:
			return err
		case !exists:
			return fmt.Errorf("index %s is gone", index)
		case health.Status == "green" || health.Status == "yellow" && health.Nodes == 1:
			return nil
		case time.Now().After(deadline):
			log.Printf("index %s is %s: it has fewer copies than it should, and a lost node can take changes with it", index, health.Status)
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// MissingFields returns the fields that body, the body of a new index, maps and
// the existing index does not. It compares names only.
func MissingFields(ctx context.Context, es *esbulk.Client, index string, body []byte) ([]string, error) {
	var want definition
	if err := json.Unmarshal(body, &want); err != nil {
		return nil, fmt.Errorf("decode index body: %w", err)
	}
	var found map[string]definition
	exists, err := get(ctx, es, "/"+index+"/_mapping", &found)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, fmt.Errorf("index %s does not exist", index)
	}
	var missing []string
	for _, has := range found {
		missing = append(missing, absent("", want.Mappings, has.Mappings)...)
	}
	slices.Sort(missing)
	return missing, nil
}

type definition struct {
	Mappings mapping `json:"mappings"`
}

type mapping struct {
	Properties map[string]mapping `json:"properties"`
}

func absent(prefix string, want, has mapping) []string {
	var names []string
	for name, field := range want.Properties {
		if existing, found := has.Properties[name]; found {
			names = append(names, absent(prefix+name+".", field, existing)...)
		} else {
			names = append(names, prefix+name)
		}
	}
	return names
}

// IsEmpty reports whether the index holds no documents, tombstones included.
func IsEmpty(ctx context.Context, es *esbulk.Client, index string) (bool, error) {
	if err := Refresh(ctx, es, index); err != nil {
		return false, err
	}
	var found struct {
		Count  int    `json:"count"`
		Shards shards `json:"_shards"`
	}
	exists, err := get(ctx, es, "/"+index+"/_count", &found)
	if err == nil {
		err = found.Shards.err(index)
	}
	return err == nil && exists && found.Count == 0, err
}

// shards says on how many copies a request failed. Elasticsearch reports that with
// status 200.
type shards struct {
	Failed   int             `json:"failed"`
	Failures json.RawMessage `json:"failures"`
}

func (s shards) err(index string) error {
	if s.Failed == 0 {
		return nil
	}
	return fmt.Errorf("%d copies of index %s failed: %s", s.Failed, index, esbulk.Snippet(s.Failures))
}

// Refresh makes everything written so far visible to searches. It fails if the
// index cannot be searched, for example because it is closed, and if one copy was
// not refreshed: the next search could go to that one and miss changes.
func Refresh(ctx context.Context, es *esbulk.Client, index string) error {
	for _, path := range []string{"/_refresh", "/_search?size=0&allow_partial_search_results=false"} {
		status, body, err := es.Do(ctx, http.MethodPost, "/"+index+path, nil)
		if err != nil {
			return err
		}
		if status != http.StatusOK {
			return fmt.Errorf("index %s cannot be searched: status %d: %s", index, status, esbulk.Snippet(body))
		}
		var answer struct {
			Shards shards `json:"_shards"`
		}
		if err := json.Unmarshal(body, &answer); err != nil {
			return fmt.Errorf("decode answer to %s of index %s: %w", path, index, err)
		}
		if err := answer.Shards.err(index); err != nil {
			return err
		}
	}
	return nil
}

// Alias says which indices an alias points to, and with which filter.
type Alias map[string]filter

type filter = map[string]any

// hideDeleted is the filter of the read alias.
func hideDeleted() filter {
	return filter{"bool": map[string]any{"must_not": map[string]any{"term": map[string]any{"deleted": true}}}}
}

// OnlyShows reports whether the alias shows exactly the live documents of index.
func (a Alias) OnlyShows(index string) bool {
	return len(a) == 1 && reflect.DeepEqual(a[index], hideDeleted())
}

// GetAlias returns an empty Alias if there is none of that name.
func GetAlias(ctx context.Context, es *esbulk.Client, name string) (Alias, error) {
	var found map[string]struct {
		Aliases map[string]struct {
			Filter filter `json:"filter"`
		} `json:"aliases"`
	}
	if _, err := get(ctx, es, "/_alias/"+name, &found); err != nil {
		return nil, err
	}
	alias := Alias{}
	for index, f := range found {
		alias[index] = f.Aliases[name].Filter
	}
	return alias, nil
}

// MoveAlias makes the alias point to index, with the filter that hides deleted
// documents, and removes it from the indices in from. Elasticsearch applies all
// of it at once, so a search never finds the alias absent or on both.
func MoveAlias(ctx context.Context, es *esbulk.Client, name string, from []string, index string) error {
	body, err := json.Marshal(moveActions(name, from, index))
	if err != nil {
		return err
	}
	status, response, err := es.Do(ctx, http.MethodPost, "/_aliases", body)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("point alias %s to index %s: status %d: %s", name, index, status, esbulk.Snippet(response))
	}
	return nil
}

func moveActions(name string, from []string, index string) map[string]any {
	var actions []any
	for _, old := range from {
		actions = append(actions, map[string]any{"remove": map[string]any{"index": old, "alias": name}})
	}
	actions = append(actions, map[string]any{
		"add": map[string]any{"index": index, "alias": name, "filter": hideDeleted()},
	})
	return map[string]any{"actions": actions}
}

// get decodes the answer unless what was asked for does not exist.
func get(ctx context.Context, es *esbulk.Client, path string, answer any) (exists bool, err error) {
	status, body, err := es.Do(ctx, http.MethodGet, path, nil)
	switch {
	case err != nil:
		return false, err
	case status == http.StatusNotFound:
		return false, nil
	case status != http.StatusOK:
		return false, fmt.Errorf("GET %s: status %d: %s", path, status, esbulk.Snippet(body))
	}
	if err := json.Unmarshal(body, answer); err != nil {
		return false, fmt.Errorf("decode answer to GET %s: %w", path, err)
	}
	return true, nil
}

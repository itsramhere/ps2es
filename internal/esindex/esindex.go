// Package esindex creates product indices and moves the read alias between them.
package esindex

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"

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

// Create creates the index from body. created is false if it already exists,
// for example because another process was faster.
func Create(ctx context.Context, es *esbulk.Client, index string, body []byte) (created bool, err error) {
	status, response, err := es.Do(ctx, http.MethodPut, "/"+index, body)
	switch {
	case err != nil:
		return false, err
	case status == http.StatusOK:
		return true, nil
	case strings.Contains(string(response), "resource_already_exists_exception"):
		return false, nil
	default:
		return false, fmt.Errorf("create index %s: status %d: %s", index, status, esbulk.Snippet(response))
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
		Count int `json:"count"`
	}
	exists, err := get(ctx, es, "/"+index+"/_count", &found)
	return exists && found.Count == 0, err
}

// Refresh makes everything written so far visible to searches. It fails if the
// index cannot be searched, for example because it is closed.
func Refresh(ctx context.Context, es *esbulk.Client, index string) error {
	for _, path := range []string{"/_refresh", "/_search?size=0&allow_partial_search_results=false"} {
		status, body, err := es.Do(ctx, http.MethodPost, "/"+index+path, nil)
		if err != nil {
			return err
		}
		if status != http.StatusOK {
			return fmt.Errorf("index %s cannot be searched: status %d: %s", index, status, esbulk.Snippet(body))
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

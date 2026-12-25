package esindex

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"elastic-proj/internal/esbulk"
	"elastic-proj/internal/transform"
)

func TestMissingFields(t *testing.T) {
	const want = `{"mappings": {"properties": {"id": {"type": "long"},
		"category_details": {"properties": {"name": {"type": "text"}, "description": {"type": "text"}}}}}}`
	example, err := os.ReadFile("../../deploy/mappings/name-prefix.json")
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		body, index string
		missing     []string
	}{
		"all there": {want, want, nil},
		"more fields": {want, `{"mappings": {"properties": {"id": {}, "extra": {},
			"category_details": {"properties": {"name": {}, "description": {}, "extra": {}}}}}}`, nil},
		"older index":          {want, `{"mappings": {"properties": {"id": {}}}}`, []string{"category_details"}},
		"part of an object":    {want, `{"mappings": {"properties": {"id": {}, "category_details": {"properties": {"name": {}}}}}}`, []string{"category_details.description"}},
		"empty index":          {want, `{"mappings": {}}`, []string{"category_details", "id"}},
		"the example mapping":  {string(transform.Index), string(example), nil},
		"the built-in mapping": {string(transform.Index), string(transform.Index), nil},
	} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprintf(w, `{"products": %s}`, c.index)
		}))
		got, err := MissingFields(t.Context(), esbulk.New(esbulk.Cluster{Nodes: []string{s.URL}}, 1000), "products", []byte(c.body))
		s.Close()
		if err != nil || !reflect.DeepEqual(got, c.missing) {
			t.Errorf("%s: got %q, %v; want %q", name, got, err, c.missing)
		}
	}
}

func TestMoveActions(t *testing.T) {
	const add = `{"add": {"index": "products_v2", "alias": "read",
		"filter": {"bool": {"must_not": {"term": {"deleted": true}}}}}}`
	for name, c := range map[string]struct {
		from []string
		want string
	}{
		"new alias": {nil, `{"actions": [` + add + `]}`},
		"removed everywhere in the same request": {[]string{"products_v0", "products_v1"}, `{"actions": [
			{"remove": {"index": "products_v0", "alias": "read"}},
			{"remove": {"index": "products_v1", "alias": "read"}},
			` + add + `]}`},
	} {
		body, err := json.Marshal(moveActions("read", c.from, "products_v2"))
		if err != nil {
			t.Fatal(err)
		}
		var got, want any
		if err := json.Unmarshal(body, &got); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal([]byte(c.want), &want); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: got %s, want %s", name, body, c.want)
		}
	}
}

func TestOnlyShows(t *testing.T) {
	filtered := hideDeleted()
	for name, c := range map[string]struct {
		alias Alias
		want  bool
	}{
		"only there":        {Alias{"v2": filtered}, true},
		"nowhere":           {Alias{}, false},
		"elsewhere":         {Alias{"v1": filtered}, false},
		"also elsewhere":    {Alias{"v1": filtered, "v2": filtered}, false},
		"without a filter":  {Alias{"v2": nil}, false},
		"with other filter": {Alias{"v2": filter{"term": map[string]any{"deleted": false}}}, false},
	} {
		if got := c.alias.OnlyShows("v2"); got != c.want {
			t.Errorf("%s: got %t", name, got)
		}
	}
}

// fake answers every path with the next of its replies, and every later request with
// the last one.
func fake(t *testing.T, replies map[string][]string) (*esbulk.Client, map[string]int) {
	t.Helper()
	asked := map[string]int{}
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		answers := replies[r.URL.Path]
		if len(answers) == 0 {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			return
		}
		fmt.Fprint(w, answers[min(asked[r.URL.Path], len(answers)-1)])
		asked[r.URL.Path]++
	}))
	t.Cleanup(s.Close)
	return esbulk.New(esbulk.Cluster{Nodes: []string{s.URL}}, 1000), asked
}

// What is written before a new index has its second copy could be lost with one node.
func TestCreateWaitsForAllCopies(t *testing.T) {
	const health = "/_cluster/health/products"
	for name, c := range map[string]struct {
		health []string
		looks  int
	}{
		"the replica comes later": {[]string{
			`{"status": "red", "number_of_data_nodes": 3}`, `{"status": "yellow", "number_of_data_nodes": 3}`,
			`{"status": "green", "number_of_data_nodes": 3}`}, 3},
		"one node, no replica":                        {[]string{`{"status": "green", "number_of_data_nodes": 1}`}, 1},
		"one node, and a replica that finds no place": {[]string{`{"status": "yellow", "number_of_data_nodes": 1}`}, 1},
	} {
		es, asked := fake(t, map[string][]string{"/products": {`{"acknowledged": true}`}, health: c.health})
		created, err := Create(t.Context(), es, "products", nil)
		if err != nil || !created || asked[health] != c.looks {
			t.Errorf("%s: created=%t, %v, after %d looks at the copies, want %d", name, created, err, asked[health], c.looks)
		}
	}
}

func TestMissingCopiesDoNotBlockForEver(t *testing.T) {
	es, asked := fake(t, map[string][]string{"/_cluster/health/products": {`{"status": "yellow", "number_of_data_nodes": 2}`}})
	if err := awaitCopies(t.Context(), es, "products", 500*time.Millisecond); err != nil || asked["/_cluster/health/products"] < 2 {
		t.Errorf("%v after %v looks", err, asked)
	}
}

// Elasticsearch reports a copy that failed with status 200.
func TestFailedCopyIsAnError(t *testing.T) {
	const good = `{"count": 0, "_shards": {"total": 2, "successful": 1, "failed": 0}}`
	const bad = `{"count": 0, "_shards": {"total": 2, "successful": 1, "failed": 1, "failures": [{"reason": "node left"}]}}`
	for name, c := range map[string]struct{ refresh, search, count string }{
		"refresh": {bad, good, good},
		"search":  {good, bad, good},
		"count":   {good, good, bad},
	} {
		es, _ := fake(t, map[string][]string{"/products/_refresh": {c.refresh}, "/products/_search": {c.search}, "/products/_count": {c.count}})
		if empty, err := IsEmpty(t.Context(), es, "products"); err == nil || empty || !strings.Contains(err.Error(), "node left") {
			t.Errorf("%s: empty=%t, %v, want the failure", name, empty, err)
		}
	}
	es, _ := fake(t, map[string][]string{"/products/_refresh": {good}, "/products/_search": {good}, "/products/_count": {good}})
	if empty, err := IsEmpty(t.Context(), es, "products"); err != nil || !empty {
		t.Errorf("empty=%t, %v; a copy without a node is no failure", empty, err)
	}
}

// A node without a master answers reads, but from an outdated copy.
func TestFindMemberLeavesLonelyNode(t *testing.T) {
	node := func(health int) *httptest.Server {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/_cluster/health" {
				w.WriteHeader(health)
			}
			fmt.Fprint(w, health)
		}))
		t.Cleanup(s.Close)
		return s
	}
	es := esbulk.New(esbulk.Cluster{Nodes: []string{node(503).URL, node(200).URL}}, 1000)
	if err := FindMember(t.Context(), es); err != nil {
		t.Fatal(err)
	}
	if _, body, err := es.Do(t.Context(), http.MethodGet, "/products/_doc/1", nil); err != nil || string(body) != "200" {
		t.Errorf("the node with %q answers afterwards, %v", body, err)
	}
}

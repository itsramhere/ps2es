package esindex

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"testing"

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
		got, err := MissingFields(t.Context(), esbulk.New(s.URL, 1000), "products", []byte(c.body))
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

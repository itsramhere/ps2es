package esindex

import (
	"encoding/json"
	"reflect"
	"testing"
)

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

package reconcile

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"elastic-proj/internal/esbulk"
)

// A reconciler that dies, or loses its node, leaves its point in time behind.
func TestPointInTimeSoonEnds(t *testing.T) {
	var asked []string
	es := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/_pit"):
			asked = append(asked, r.URL.Query().Get("keep_alive"))
			io.WriteString(w, `{"id": "p"}`)
		case strings.HasSuffix(r.URL.Path, "/_search"):
			io.WriteString(w, `{"pit_id": "p", "hits": {"hits": []}}`)
		default:
			io.WriteString(w, `{"_shards": {"total": 1, "successful": 1, "failed": 0}}`)
		}
	}))
	defer es.Close()
	r := &reconciler{cfg: Config{Index: "i", PageSize: 1}, es: esbulk.New(esbulk.Cluster{Nodes: []string{es.URL}}, 1<<20)}
	if err := r.eachPageOfLiveIDs(t.Context(), func([]string) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if len(asked) != 1 {
		t.Fatalf("%d points in time, want 1", len(asked))
	}
	if d, err := time.ParseDuration(asked[0]); err != nil || d > time.Minute {
		t.Errorf("it stays for %s, %v, and keeps a node from taking its copy back", asked[0], err)
	}
}

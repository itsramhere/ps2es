package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"elastic-proj/internal/esbulk"
	"elastic-proj/internal/transform"
)

// A starting Elasticsearch answers 404 for indices that do exist. That must not
// look like a lost index.
func TestEnsureIndexWaitsForClusterState(t *testing.T) {
	healthChecks := 0
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		loaded := healthChecks >= 2
		switch {
		case strings.HasPrefix(r.URL.Path, "/_cluster/health"):
			healthChecks++
			if healthChecks < 2 {
				w.WriteHeader(http.StatusRequestTimeout)
			}
		case r.Method != http.MethodHead && r.URL.Path != "/products/_mapping":
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		case !loaded:
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodGet:
			fmt.Fprintf(w, `{"products": %s}`, transform.Index)
		}
	}))
	defer s.Close()
	if err := ensureIndex(t.Context(), esbulk.New(esbulk.Cluster{Nodes: []string{s.URL}}, 1000), "products", "read", "group", true); err != nil {
		t.Error(err)
	}
}

package esbulk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

type reply struct {
	status int
	body   string
}

// server answers the nth request with the nth reply, and every later one with
// the last. requests holds the bodies it received.
type server struct {
	*httptest.Server
	requests []string
}

func serve(t *testing.T, replies ...reply) (*Client, *server) {
	t.Helper()
	s := &server{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		if r.Method != http.MethodPost || r.URL.Path != "/products/_bulk" {
			t.Errorf("got %s %s, want POST /products/_bulk", r.Method, r.URL.Path)
		}
		next := replies[min(len(s.requests), len(replies)-1)]
		s.requests = append(s.requests, string(body))
		w.WriteHeader(next.status)
		io.WriteString(w, next.body)
	}))
	t.Cleanup(s.Close)
	c := New(Cluster{Nodes: []string{s.URL}}, 1<<20)
	c.minBackoff, c.maxBackoff = time.Millisecond, 5*time.Millisecond
	return c, s
}

func ok(items ...string) reply {
	return reply{200, `{"items":[` + strings.Join(items, ",") + `]}`}
}

func done(status int) string { return fmt.Sprintf(`{"index":{"status":%d}}`, status) }

func failed(status int, kind string) string {
	return fmt.Sprintf(`{"index":{"status":%d,"error":{"type":%q,"reason":"because"}}}`, status, kind)
}

func op(id string, version int64) Op {
	return Op{ID: id, Version: version, Source: fmt.Appendf(nil, `{"n":%d}`, version)}
}

func write(t *testing.T, c *Client, ops ...Op) ([]Result, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	return c.Write(ctx, "products", ops)
}

func outcomes(results []Result) []Outcome {
	var out []Outcome
	for _, r := range results {
		out = append(out, r.Outcome)
	}
	return out
}

func TestWriteSendsExternalVersions(t *testing.T) {
	c, s := serve(t, ok(done(201)))
	if _, err := write(t, c, op("7", 9007199254740993)); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(s.requests[0], "\n")
	if len(lines) != 3 || lines[2] != "" {
		t.Fatalf("got %q, want two lines, each ended by a newline", s.requests[0])
	}
	var action map[string]struct {
		ID          string      `json:"_id"`
		Version     json.Number `json:"version"`
		VersionType string      `json:"version_type"`
	}
	if err := json.Unmarshal([]byte(lines[0]), &action); err != nil {
		t.Fatal(err)
	}
	if got, found := action["index"]; !found || got.ID != "7" || got.Version != "9007199254740993" || got.VersionType != "external" {
		t.Errorf("action %s, want index with _id 7 and external version 9007199254740993", lines[0])
	}
	if lines[1] != `{"n":9007199254740993}` {
		t.Errorf("source %s", lines[1])
	}
}

func TestWriteRetriesOnlyFailedItems(t *testing.T) {
	c, s := serve(t,
		ok(done(201), failed(429, "es_rejected_execution_exception"), failed(409, "version_conflict_engine_exception"),
			failed(503, "unavailable_shards_exception"), failed(400, "document_parsing_exception")),
		ok(failed(429, "es_rejected_execution_exception"), done(200)),
		ok(failed(409, "version_conflict_engine_exception")),
	)
	results, err := write(t, c, op("a", 1), op("b", 2), op("c", 3), op("d", 4), op("e", 5))
	if err != nil {
		t.Fatal(err)
	}
	if want := []Outcome{Indexed, Superseded, Superseded, Indexed, Rejected}; !reflect.DeepEqual(outcomes(results), want) {
		t.Errorf("outcomes %v, want %v", outcomes(results), want)
	}
	if !strings.Contains(results[4].Reason, "document_parsing_exception") || !strings.Contains(results[4].Reason, "because") {
		t.Errorf("reason %q does not explain the rejection", results[4].Reason)
	}
	if want := []string{"a b c d e", "b d", "b"}; !reflect.DeepEqual(sentIDs(t, s), want) {
		t.Errorf("requests held %q, want %q", sentIDs(t, s), want)
	}
	if n := c.Retries(); n != 2 {
		t.Errorf("counted %d retries, want 2", n)
	}
}

// sentIDs lists the document ids of each request.
func sentIDs(t *testing.T, s *server) []string {
	t.Helper()
	var all []string
	for _, body := range s.requests {
		var ids []string
		for i, line := range strings.Split(strings.TrimSpace(body), "\n") {
			if i%2 == 1 {
				continue
			}
			var action struct {
				Index struct {
					ID string `json:"_id"`
				} `json:"index"`
			}
			if err := json.Unmarshal([]byte(line), &action); err != nil {
				t.Fatal(err)
			}
			ids = append(ids, action.Index.ID)
		}
		all = append(all, strings.Join(ids, " "))
	}
	return all
}

func TestWriteStopsOnSystemicErrors(t *testing.T) {
	for name, r := range map[string]reply{
		"index read-only":   ok(done(201), failed(403, "cluster_block_exception")),
		"item unauthorized": ok(done(201), failed(401, "security_exception")),
		"index closed":      ok(done(201), failed(400, "index_closed_exception")),
		"wrong mapping":     ok(done(201), failed(400, "strict_dynamic_mapping_exception")),
		"missing results":   ok(done(201)),
		"request rejected":  {400, `{"error":"bad"}`},
		"unauthorized":      {401, `{}`},
		"forbidden":         {403, `{}`},
		"not found":         {404, `{}`},
		"too large":         {413, ``},
		"redirect":          {302, ``},
	} {
		t.Run(name, func(t *testing.T) {
			c, s := serve(t, r)
			results, err := write(t, c, op("a", 1), op("b", 2))
			if err == nil || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("results %v, err %v, want an immediate error", results, err)
			}
			if len(s.requests) != 1 {
				t.Errorf("sent %d requests, want 1", len(s.requests))
			}
		})
	}
}

// A node says that the index is missing also if only its own copy is. The indexer would
// stop for good, so it has to be true.
func TestMissingIndexIsCheckedFirst(t *testing.T) {
	for name, exists := range map[string]bool{"index missing": false, "copy missing": true} {
		t.Run(name, func(t *testing.T) {
			writes := 0
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/_cluster/health":
				case r.Method == http.MethodHead && r.URL.Path == "/products":
					if !exists {
						w.WriteHeader(http.StatusNotFound)
					}
				case writes == 0:
					writes++
					io.WriteString(w, ok(done(201), failed(404, "index_not_found_exception")).body)
				default:
					writes++
					io.WriteString(w, ok(done(201)).body)
				}
			}))
			defer s.Close()
			c := New(Cluster{Nodes: []string{s.URL}}, 1<<20)
			c.minBackoff = time.Millisecond
			results, err := write(t, c, op("a", 1), op("b", 2))
			if exists && (err != nil || !reflect.DeepEqual(outcomes(results), []Outcome{Indexed, Indexed}) || writes != 2) {
				t.Errorf("results %v, err %v after %d writes, want both indexed after 2", results, err, writes)
			}
			if !exists && (err == nil || !strings.Contains(err.Error(), "index_not_found_exception") || writes != 1) {
				t.Errorf("err %v after %d writes, want an immediate error", err, writes)
			}
		})
	}
}

func TestWriteRetriesWholeRequest(t *testing.T) {
	c, s := serve(t, reply{503, "down"}, reply{429, "busy"}, reply{500, ""}, ok(done(201)))
	results, err := write(t, c, op("a", 1))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(outcomes(results), []Outcome{Indexed}) || len(s.requests) != 4 {
		t.Errorf("outcomes %v after %d requests, want Indexed after 4", outcomes(results), len(s.requests))
	}
}

func TestWriteRetriesNetworkErrors(t *testing.T) {
	requests := 0
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		switch requests {
		case 1: // no response at all
			panic(http.ErrAbortHandler)
		case 2: // a response cut short
			w.Header().Set("Content-Length", "1000")
			io.WriteString(w, `{"items":[`)
		default:
			io.WriteString(w, `{"items":[{"index":{"status":409}}]}`)
		}
	}))
	defer s.Close()
	c := New(Cluster{Nodes: []string{s.URL}}, 1<<20)
	c.minBackoff = time.Millisecond
	results, err := write(t, c, op("a", 1))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(outcomes(results), []Outcome{Superseded}) {
		t.Errorf("outcomes %v, want Superseded", outcomes(results))
	}
}

func TestWriteStopsWhenCancelled(t *testing.T) {
	for name, r := range map[string]reply{
		"request keeps failing": {503, ""},
		"item keeps failing":    ok(failed(429, "es_rejected_execution_exception")),
	} {
		t.Run(name, func(t *testing.T) {
			c, _ := serve(t, r)
			c.minBackoff, c.maxBackoff = time.Hour, time.Hour // only ctx can end the wait
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			if _, err := c.Write(ctx, "products", []Op{op("a", 1)}); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("err %v, want the context's error", err)
			}
		})
	}
}

func TestWriteBoundsRequestsByBytes(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		n := strings.Count(string(body), "\n") / 2
		if len(body) > 1000 && n > 1 {
			t.Errorf("request of %d bytes with %d documents, want at most 1000 bytes", len(body), n)
		}
		var items []string
		for _, line := range strings.Split(string(body), "\n") {
			if strings.Contains(line, `"stale"`) {
				items = append(items, done(409))
			} else if strings.Contains(line, `"_id"`) {
				items = append(items, done(201))
			}
		}
		io.WriteString(w, ok(items...).body)
	}))
	defer s.Close()

	var ops []Op
	for i := range 20 {
		ops = append(ops, Op{ID: fmt.Sprint(i), Version: 1, Source: []byte(`"` + strings.Repeat("x", 300) + `"`)})
	}
	ops[7].Source = []byte(`"` + strings.Repeat("x", 5000) + `"`) // larger than the limit by itself
	ops[13].ID = "stale"
	results, err := write(t, New(Cluster{Nodes: []string{s.URL}}, 1000), ops...)
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range results {
		want := Indexed
		if i == 13 {
			want = Superseded
		}
		if r.Outcome != want {
			t.Errorf("op %d: outcome %v, want %v", i, r.Outcome, want)
		}
	}
	if len(results) != 20 {
		t.Errorf("%d results, want 20", len(results))
	}
}

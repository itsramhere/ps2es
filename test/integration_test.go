//go:build integration

package test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// TestPipeline must not run beside anything else that writes to products, so it
// is not parallel: its later steps need the first index to stay unchanged.
func TestPipeline(t *testing.T) {
	tg := newTarget(t, topic)
	changes := startLoad(t)
	p := start(t, tg)
	changes.wait(t, 600)
	changes.stop()
	waitConverged(t, tg)

	if len(changes.deleted) == 0 {
		t.Fatal("the load deleted nothing")
	}
	original := documents(t, tg.index)
	visible := documents(t, tg.alias)
	for _, id := range changes.deleted {
		want := map[string]any{"id": json.Number(fmt.Sprint(id)), "deleted": true}
		if !reflect.DeepEqual(original[id].Source, want) {
			t.Fatalf("index holds %v for deleted row %d, want %v", original[id].Source, id, want)
		}
		if doc, found := visible[id]; found {
			t.Fatalf("alias shows deleted row %d: %v", id, doc.Source)
		}
	}
	p.stop()

	t.Run("replay changes nothing", func(t *testing.T) {
		replay := tg
		replay.group += "-replay"
		deleteGroupAfter(t, replay.group)
		p := start(t, replay)
		waitDrained(t, replay)
		counts := p.stop()
		if counts["superseded"] == 0 || counts["indexed"] != 0 {
			t.Errorf("counts %v, want events superseded and none indexed", counts)
		}
		// This compares _version and _seq_no too.
		if diff := firstDifference(documents(t, tg.index), original, func(a, b document) bool {
			return reflect.DeepEqual(a, b)
		}); diff != "" {
			t.Error(diff)
		}
	})

	t.Run("shuffled duplicates give the same documents", func(t *testing.T) {
		events := readAll(t, topic)
		var shuffled []*kgo.Record
		for i, e := range events {
			for range 1 + i%2 { // every second event twice
				shuffled = append(shuffled, &kgo.Record{Key: e.Key, Value: e.Value})
			}
		}
		r := rand.New(rand.NewPCG(1, 2))
		r.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
		const partitions = 3
		tg := newTarget(t, newTopic(t, partitions, nil))
		for _, e := range shuffled {
			e.Topic, e.Partition = tg.topic, r.Int32N(partitions) // one row's events cross partitions
		}
		send(t, shuffled...)

		p := start(t, tg, "-batch-records", "200")
		waitDrained(t, tg)
		if counts := p.stop(); counts["events"] != len(shuffled) || counts["superseded"] == 0 {
			t.Errorf("counts %v, want %d events, some superseded", counts, len(shuffled))
		}
		if diff := firstDifference(documents(t, tg.index), original, func(a, b document) bool {
			return a.Version == b.Version && reflect.DeepEqual(a.Source, b.Source)
		}); diff != "" {
			t.Error(diff)
		}
	})
}

func firstDifference(got, want map[int64]document, equal func(a, b document) bool) string {
	for id := range maps.Keys(want) {
		if g, found := got[id]; !found || !equal(g, want[id]) {
			return fmt.Sprintf("document %d (found=%t) differs\n got %.600v\nwant %.600v", id, found, g, want[id])
		}
	}
	if len(got) != len(want) {
		return fmt.Sprintf("%d documents, want %d", len(got), len(want))
	}
	return ""
}

func TestStaleUpdateDoesNotResurrect(t *testing.T) {
	t.Parallel()
	tg := newTarget(t, newTopic(t, 1, nil))
	p := start(t, tg)
	names := func() []any {
		var names []any
		for _, doc := range documents(t, tg.alias) {
			names = append(names, doc.Source["name"])
		}
		return names
	}
	deliver := func(id, lsn int64, row map[string]any) {
		t.Helper()
		send(t, event(tg.topic, id, lsn, row))
		waitDrained(t, tg)
	}

	deliver(1, 100, productRow(1, "first"))
	if got := names(); !reflect.DeepEqual(got, []any{"first"}) {
		t.Fatalf("alias shows %v, want the first version", got)
	}
	// Make Elasticsearch forget real deletes at once instead of after a minute.
	if status, body := request(t, http.MethodPut, "/"+tg.index+"/_settings", `{"index.gc_deletes":"1ms"}`); status != http.StatusOK {
		t.Fatalf("%d %s", status, body)
	}
	deliver(1, 300, nil)
	for range 2 {
		time.Sleep(300 * time.Millisecond)
		request(t, http.MethodPost, "/"+tg.index+"/_refresh", "")
	}
	deliver(1, 200, productRow(1, "stale"))
	if got := names(); got != nil {
		t.Errorf("alias shows %v after a delete, want nothing", got)
	}
	deliver(1, 400, productRow(1, "reinserted"))
	if got := names(); !reflect.DeepEqual(got, []any{"reinserted"}) {
		t.Errorf("alias shows %v, want the reinserted row", got)
	}
	p.stop()
}

func TestDeadLetters(t *testing.T) {
	t.Parallel()
	tg := newTarget(t, newTopic(t, 1, nil))
	refused := productRow(2, "refused by Elasticsearch")
	refused["price"] = "NaN" // Postgres allows it, a number field does not
	events := []*kgo.Record{
		event(tg.topic, 1, 100, productRow(1, "before")),
		{Topic: tg.topic, Key: []byte(`{"id":9}`), Value: []byte(`{oops`)},
		{Topic: tg.topic, Key: []byte(`{"id":1}`), Value: nil}, // a tombstone
		event(tg.topic, 2, 101, refused),
		{Topic: tg.topic, Key: nil, Value: []byte{}},
		event(tg.topic, 3, 102, productRow(3, "after")),
	}
	send(t, events...)
	p := start(t, tg)
	waitDrained(t, tg)

	got := slices.Sorted(maps.Keys(documents(t, tg.alias)))
	if want := []int64{1, 3}; !reflect.DeepEqual(got, want) {
		t.Errorf("indexed ids %v, want %v", got, want)
	}
	letters := map[string]*kgo.Record{}
	for _, letter := range readAll(t, tg.topic+".dlq") {
		headers := map[string]string{}
		for _, h := range letter.Headers {
			headers[h.Key] = string(h.Value)
		}
		if headers["error"] == "" || headers["topic"] != tg.topic || headers["partition"] != "0" {
			t.Errorf("headers %v", headers)
		}
		letters[headers["offset"]] = letter
	}
	if len(letters) != 3 {
		t.Errorf("%d dead letters, want 3", len(letters))
	}
	for _, offset := range []int{1, 3, 4} {
		letter := letters[fmt.Sprint(offset)]
		if letter == nil {
			t.Errorf("no dead letter for offset %d", offset)
			continue
		}
		if !bytes.Equal(letter.Key, events[offset].Key) || !bytes.Equal(letter.Value, events[offset].Value) {
			t.Errorf("dead letter for offset %d holds %s = %s", offset, letter.Key, letter.Value)
		}
	}
	if counts := p.stop(); counts["dead-lettered"] != 3 || counts["indexed"] != 2 {
		t.Errorf("counts %v, want 3 dead-lettered and 2 indexed", counts)
	}
}

func TestUnwrittenDeadLetterIsNotCommitted(t *testing.T) {
	t.Parallel()
	tooSmall := "200"
	tg := newTarget(t, newTopic(t, 1, map[string]*string{"max.message.bytes": &tooSmall}))
	send(t, &kgo.Record{Topic: tg.topic, Key: []byte(`{"id":1}`), Value: []byte(strings.Repeat("x", 1000))})
	if out, err := start(t, tg).wait(); err == nil || !strings.Contains(out, tg.topic+".dlq") {
		t.Errorf("exit error %v, want a failure that names the dead-letter topic:\n%s", err, out)
	}
	committed, left, err := lag(tg)
	must(t, err)
	if committed != 0 || left != 1 {
		t.Errorf("committed %d events, %d left, want the event to stay uncommitted", committed, left)
	}
}

// crashPoint is a proxy in front of Elasticsearch that holds one bulk request,
// so that something can happen at an exact moment, such as the death of its sender.
type crashPoint struct {
	*httptest.Server
	arm     chan bool     // true: hold after Elasticsearch has answered, false: before it has seen the request
	held    chan string   // receives the request's body once it is held
	release chan struct{} // lets a request go on that Elasticsearch has not seen
}

func newCrashPoint(t *testing.T) *crashPoint {
	u, err := url.Parse(elasticsearchNodes[0])
	must(t, err)
	proxy := httputil.NewSingleHostReverseProxy(u)
	c := &crashPoint{arm: make(chan bool, 1), held: make(chan string, 1), release: make(chan struct{})}
	c.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/_bulk") {
			proxy.ServeHTTP(w, r)
			return
		}
		select {
		case applied := <-c.arm:
			// The server notices a lost client only once the body is read.
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			if applied {
				proxy.ServeHTTP(httptest.NewRecorder(), r)
			}
			c.held <- string(body)
			select {
			case <-c.release:
				proxy.ServeHTTP(w, r)
			case <-r.Context().Done():
			}
		default:
			proxy.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(c.Close)
	return c
}

// waitHeld returns the body of the held request.
func (c *crashPoint) waitHeld(t *testing.T) string {
	t.Helper()
	select {
	case body := <-c.held:
		return body
	case <-time.After(patience):
		t.Fatal("no bulk request to interrupt")
		return ""
	}
}

func TestKilledIndexerConverges(t *testing.T) {
	t.Parallel()
	tg := newTarget(t, topic)
	changes := startLoad(t)
	changes.wait(t, 200)
	es := newCrashPoint(t)
	flags := []string{"-elasticsearch", es.URL, "-batch-records", "50"}

	var before int64
	for i, applied := range []bool{false, true, false} {
		p := start(t, tg, flags...)
		// Get past the point of the last crash first.
		eventually(t, "progress", func() error {
			committed, _, err := lag(tg)
			if err == nil && committed <= before {
				err = fmt.Errorf("still at %d committed events", committed)
			}
			return err
		})
		es.arm <- applied
		es.waitHeld(t)
		p.kill()
		committed, left, err := lag(tg)
		must(t, err)
		if left == 0 {
			t.Errorf("crash %d: every event was committed while a batch was still in flight", i)
		}
		t.Logf("crash %d (batch applied: %t): %d events committed, %d left", i, applied, committed, left)
		before = committed
	}
	p := start(t, tg)
	changes.stop()
	waitConverged(t, tg)
	p.stop()
}

func TestTwoIndexersShareTheWork(t *testing.T) {
	t.Parallel()
	tg := newTarget(t, topic)
	changes := startLoad(t)
	// Started together, they also race to create the index and the alias.
	stays, leaves := start(t, tg), start(t, tg)
	eventually(t, "both indexers get partitions", func() error {
		groups, err := admin.DescribeGroups(t.Context(), tg.group)
		if err != nil {
			return err
		}
		group := groups[tg.group]
		busy := 0
		for _, m := range group.Members {
			if a, ok := m.Assigned.AsConsumer(); ok && len(a.Topics) > 0 && len(a.Topics[0].Partitions) > 0 {
				busy++
			}
		}
		if group.State != "Stable" || busy != 2 {
			return fmt.Errorf("group is %s with %d busy members", group.State, busy)
		}
		return nil
	})
	changes.wait(t, 300)
	if counts := leaves.stop(); counts["events"] == 0 {
		t.Error("the indexer that left had done nothing")
	}
	changes.wait(t, 300)
	changes.stop()
	waitConverged(t, tg)
	if counts := stays.stop(); counts["events"] == 0 {
		t.Error("the indexer that stayed had done nothing")
	}
}

func TestRefusesToContinueWithoutIndex(t *testing.T) {
	t.Parallel()
	tg := newTarget(t, newTopic(t, 1, nil))
	send(t, event(tg.topic, 1, 100, productRow(1, "one")))
	p := start(t, tg)
	waitDrained(t, tg)

	// While it runs, the loss shows up at the next write.
	deleteIndex(t, tg.index)
	send(t, event(tg.topic, 2, 101, productRow(2, "two")))
	if out, err := p.wait(); err == nil || !strings.Contains(out, "index_not_found_exception") {
		t.Errorf("exit error %v, want a failure about the missing index:\n%s", err, out)
	}
	if letters := readAll(t, tg.topic+".dlq"); len(letters) != 0 {
		t.Errorf("%d good events were dead-lettered", len(letters))
	}

	out, err := start(t, tg).wait()
	if err == nil || !strings.Contains(out, tg.index) || !strings.Contains(out, tg.group) {
		t.Errorf("exit error %v, want a refusal that names the index and the group:\n%s", err, out)
	}
	if status, _ := request(t, http.MethodHead, "/"+tg.index, ""); status != http.StatusNotFound {
		t.Errorf("HEAD index: %d, want it to stay missing", status)
	}
	if committed, _, err := lag(tg); err != nil || committed != 1 {
		t.Errorf("committed %d events (%v), want only the first", committed, err)
	}
}

func TestExistingAliasIsNotMoved(t *testing.T) {
	t.Parallel()
	first := newTarget(t, newTopic(t, 1, nil))
	second := newTarget(t, first.topic)
	second.alias = first.alias
	send(t, event(first.topic, 1, 100, productRow(1, "one")))
	for _, tg := range []target{first, second} {
		p := start(t, tg)
		waitDrained(t, tg)
		p.stop()
	}
	expectAlias(t, first.alias, first.index)
}

func expectAlias(t *testing.T, alias, index string) {
	t.Helper()
	_, body := request(t, http.MethodGet, "/_alias/"+alias, "")
	var indices map[string]any
	must(t, json.Unmarshal(body, &indices))
	if got := slices.Collect(maps.Keys(indices)); !reflect.DeepEqual(got, []string{index}) {
		t.Fatalf("alias points to %v, want only %s", got, index)
	}
}

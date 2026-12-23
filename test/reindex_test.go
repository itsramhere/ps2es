//go:build integration

package test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The reindexer's documented exit codes.
const (
	done     = 0
	refused  = 1
	rejected = 3
)

const prefixMapping = "../deploy/mappings/name-prefix.json"

// reindex runs one subcommand of the reindexer, requires its exit code and
// returns what it printed.
func reindex(t *testing.T, code int, command string, tg target, flags ...string) string {
	t.Helper()
	return expectExit(t, launchReindexer(t, command, tg, flags...), code)
}

func launchReindexer(t *testing.T, command string, tg target, flags ...string) *process {
	t.Helper()
	return launch(t, reindexerBinary, slices.Concat([]string{command}, tg.flags(), flags)...)
}

func expectExit(t *testing.T, p *process, code int) string {
	t.Helper()
	out, _ := p.wait()
	t.Logf("%v exited with %d:\n%s", p.cmd.Args[1:], p.cmd.ProcessState.ExitCode(), out)
	if got := p.cmd.ProcessState.ExitCode(); got != code {
		t.Fatalf("exit code %d, want %d", got, code)
	}
	return out
}

func waitMember(t *testing.T, tg target) {
	t.Helper()
	eventually(t, "indexer joins "+tg.group, func() error {
		groups, err := admin.DescribeGroups(t.Context(), tg.group)
		if err == nil && len(groups[tg.group].Members) == 0 {
			err = errors.New("no members")
		}
		return err
	})
}

// startingOffsets returns the group's offsets, of which there must be some.
func startingOffsets(t *testing.T, tg target) map[int32]int64 {
	t.Helper()
	found, err := admin.FetchOffsets(t.Context(), tg.group)
	must(t, err)
	offsets := map[int32]int64{}
	for partition, o := range found[tg.topic] {
		offsets[partition] = o.At
	}
	if len(offsets) == 0 {
		t.Fatalf("group %s has no offsets", tg.group)
	}
	return offsets
}

func topicEnd(t *testing.T) kadm.ListedOffsets { return endsOf(t, topic) }

func endsOf(t *testing.T, topics ...string) kadm.ListedOffsets {
	t.Helper()
	ends, err := admin.ListEndOffsets(t.Context(), topics...)
	must(t, err)
	must(t, ends.Error())
	return ends
}

// waitEvents waits until the topic holds a change of each id after from.
func waitEvents(t *testing.T, from kadm.ListedOffsets, ids ...int64) {
	t.Helper()
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = fmt.Sprintf(`{"id":%d}`, id)
	}
	waitKeys(t, from, keys...)
}

// waitKeys waits until the topics hold an event with each key after from.
func waitKeys(t *testing.T, from kadm.ListedOffsets, keys ...string) {
	t.Helper()
	consumer, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumePartitions(from.KOffsets()))
	must(t, err)
	defer consumer.Close()
	ctx, cancel := context.WithTimeout(t.Context(), patience)
	defer cancel()
	missing := map[string]bool{}
	for _, key := range keys {
		missing[key] = true
	}
	for len(missing) > 0 {
		fetches := consumer.PollFetches(ctx)
		must(t, fetches.Err())
		fetches.EachRecord(func(r *kgo.Record) { delete(missing, string(r.Key)) })
	}
}

// newFirstCatalogue returns a catalogue whose rows come first in the table, so
// that they are in the first page that a build reads.
func newFirstCatalogue(t *testing.T, tg target) *catalogue {
	c := newCatalogue(t, tg)
	c.next = -c.next
	return c
}

// addDelivered adds n rows and waits until their events are in the topic, so that
// a later event of one of them can only be a later change.
func (c *catalogue) addDelivered(n int) []int64 {
	c.t.Helper()
	end := topicEnd(c.t)
	var added []int64
	for range n {
		added = append(added, c.add())
	}
	waitEvents(c.t, end, added...)
	return added
}

func (c *catalogue) rename(id int64, name string) {
	c.t.Helper()
	_, err := db.Exec(c.t.Context(), `UPDATE products SET name = $2 WHERE id = $1`, id, name)
	must(c.t, err)
}

func (c *catalogue) delete(id int64) {
	c.t.Helper()
	_, err := db.Exec(c.t.Context(), `DELETE FROM products WHERE id = $1`, id)
	must(c.t, err)
}

func (c *catalogue) waitName(id int64, name string) {
	c.t.Helper()
	eventually(c.t, fmt.Sprintf("document %d is named %s", id, name), func() error {
		if d, _ := c.doc(id); d.Source["name"] != name {
			return fmt.Errorf("version %d, name %v", d.Version, d.Source["name"])
		}
		return nil
	})
}

// searches looks for the same rows through an alias, over and over. Each answer
// must hold all of them.
type searches struct {
	cancel context.CancelFunc
	wg     sync.WaitGroup
	done   atomic.Int64
	failed chan error
}

func startSearches(t *testing.T, alias string, ids []int64) *searches {
	ctx, cancel := context.WithCancel(t.Context())
	s := &searches{cancel: cancel, failed: make(chan error, 1)}
	t.Cleanup(s.stop)
	query, err := json.Marshal(map[string]any{
		"size": 0, "track_total_hits": true, "query": map[string]any{"terms": map[string]any{"id": ids}},
	})
	must(t, err)
	for range 3 {
		s.wg.Go(func() {
			for ctx.Err() == nil {
				if err := searchOnce(alias, query, len(ids)); err != nil {
					select {
					case s.failed <- fmt.Errorf("search %d: %w", s.done.Load(), err):
					default: // the first failure is enough
					}
					return
				}
				s.done.Add(1)
			}
		})
	}
	return s
}

func searchOnce(alias string, query []byte, want int) error {
	client := http.Client{Timeout: patience}
	resp, err := client.Post(elasticsearchURL+"/"+alias+"/_search", "application/json", strings.NewReader(string(query)))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var answer struct {
		Error  json.RawMessage `json:"error"`
		Shards struct {
			Failed int `json:"failed"`
		} `json:"_shards"`
		Hits struct {
			Total struct {
				Value int `json:"value"`
			} `json:"total"`
		} `json:"hits"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&answer); err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK || answer.Shards.Failed > 0 {
		return fmt.Errorf("status %d, %d failed shards: %.300s", resp.StatusCode, answer.Shards.Failed, answer.Error)
	}
	if answer.Hits.Total.Value != want {
		return fmt.Errorf("found %d rows, want %d", answer.Hits.Total.Value, want)
	}
	return nil
}

func (s *searches) stop() {
	s.cancel()
	s.wg.Wait()
}

// check fails the test if any search so far has failed, and waits for some more.
func (s *searches) check(t *testing.T) {
	t.Helper()
	goal := s.done.Load() + 20
	eventually(t, "searches", func() error {
		select {
		case err := <-s.failed:
			t.Fatal(err)
		default:
		}
		if n := s.done.Load(); n < goal {
			return fmt.Errorf("%d of %d searches", n, goal)
		}
		return nil
	})
}

// prefixHits counts the given rows among those that the alias finds by the start
// of a name, which only the new mapping supports.
func prefixHits(t *testing.T, alias, prefix string, ids []int64) int {
	t.Helper()
	request(t, http.MethodPost, "/"+alias+"/_refresh", "")
	query, err := json.Marshal(map[string]any{"query": map[string]any{"bool": map[string]any{
		"must":   map[string]any{"match": map[string]any{"name.prefix": prefix}},
		"filter": map[string]any{"terms": map[string]any{"id": ids}},
	}}})
	must(t, err)
	status, body := request(t, http.MethodPost, "/"+alias+"/_count", string(query))
	var answer struct {
		Count int `json:"count"`
	}
	must(t, json.Unmarshal(body, &answer))
	if status != http.StatusOK {
		t.Fatalf("%d %s", status, body)
	}
	return answer.Count
}

// TestReindexUnderLoad compares the whole table, so like TestPipeline it must
// not run beside anything else that writes to it.
func TestReindexUnderLoad(t *testing.T) {
	old := newTarget(t, topic)
	next := newTarget(t, topic)
	next.alias = old.alias

	startFanout(t) // the switch waits for what it has to do
	changes := startLoad(t)
	c := newCatalogue(t, old)
	var always []int64
	for range 20 {
		always = append(always, c.add())
	}
	reindex(t, done, "build", old)
	oldIndexer := start(t, old) // it also creates the alias
	waitMember(t, old)
	expectAlias(t, old.alias, old.index)
	request(t, http.MethodPost, "/"+old.index+"/_refresh", "")
	// The searches must keep finding a row that changes all the time.
	stopChurn := c.churn(always[0], c.unused())

	searches := startSearches(t, old.alias, always)
	searches.check(t)
	if n := prefixHits(t, old.alias, "näm", always); n != 0 {
		t.Fatalf("the old mapping already finds %d names by prefix", n)
	}

	reindex(t, done, "build", next, "-mapping", prefixMapping)
	searches.check(t)
	expectAlias(t, old.alias, old.index)
	changes.wait(t, 50)
	nextIndexer := start(t, next)
	waitMember(t, next)
	reindex(t, done, "switch", next)
	expectAlias(t, old.alias, next.index)
	searches.check(t)
	changes.wait(t, 50)
	changes.stop()
	stopChurn()
	waitConverged(t, next)
	if n := prefixHits(t, old.alias, "näm", always); n != len(always) {
		t.Errorf("the new mapping finds %d of %d names by prefix", n, len(always))
	}

	changes = startLoad(t)
	changes.wait(t, 50)
	reindex(t, done, "switch", old)
	expectAlias(t, old.alias, old.index)
	searches.check(t)
	changes.wait(t, 50)
	changes.stop()
	waitConverged(t, old)
	searches.check(t)
	searches.stop()
	t.Logf("%d searches", searches.done.Load())
	oldIndexer.stop()
	nextIndexer.stop()
}

// The subtests run beside each other, but not beside other tests: some of those
// add rows that cannot be indexed, which would change the exit code of a build.
func TestChangesDuringBuild(t *testing.T) {
	t.Run("a transaction commits after its row was read", func(t *testing.T) {
		t.Parallel()
		tg := newTarget(t, topic)
		c := newCatalogue(t, tg)
		id := c.add()
		tx, err := db.Begin(t.Context())
		must(t, err)
		defer tx.Rollback(context.Background()) // fails after the commit
		_, err = tx.Exec(t.Context(), `UPDATE products SET name = 'committed late' WHERE id = $1`, id)
		must(t, err)
		c.add() // its commit moves the log position past the update

		reindex(t, done, "build", tg)
		if d, _ := c.doc(id); d.Source["name"] != "Näme" {
			t.Fatalf("the build wrote %v, want the row as it was before the commit", d.Source)
		}
		must(t, tx.Commit(t.Context()))
		indexer := start(t, tg)
		c.waitName(id, "committed late")
		indexer.stop()
	})

	for name, indexerFirst := range map[string]bool{
		"events are indexed before the rows that were read": true,
		"events are indexed after the rows that were read":  false,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tg := newTarget(t, topic)
			c := newFirstCatalogue(t, tg)
			rows := c.addDelivered(3)
			renamed, deleted, untouched := rows[0], rows[1], rows[2]

			es := newCrashPoint(t)
			es.arm <- false
			build := launchReindexer(t, "build", tg, "-elasticsearch", es.URL)
			body := es.waitHeld(t)
			for _, id := range []int64{renamed, deleted} {
				if !strings.Contains(body, fmt.Sprintf(`"_id":"%d"`, id)) {
					t.Fatalf("the held request does not hold row %d", id)
				}
			}
			// The build has read these rows and written nothing.
			end := topicEnd(t)
			c.rename(renamed, "new")
			c.delete(deleted)
			var indexer *process
			if indexerFirst {
				indexer = start(t, tg)
				c.waitName(renamed, "new")
				c.waitIndexed(deleted, false)
			} else {
				waitEvents(t, end, renamed, deleted)
			}
			es.release <- struct{}{}
			expectExit(t, build, done)
			if !indexerFirst {
				if d, _ := c.doc(deleted); d.Source["name"] != "Näme" {
					t.Fatalf("the build wrote %v, want the row as it was read", d.Source)
				}
				indexer = start(t, tg)
			}

			waitDrained(t, tg)
			c.waitName(renamed, "new")
			c.expectTombstone(deleted)
			c.waitName(untouched, "Näme")
			if _, found := documents(t, tg.alias)[deleted]; found {
				t.Error("the alias shows the deleted row")
			}
			indexer.stop()
		})
	}

	t.Run("killed and run again", func(t *testing.T) {
		t.Parallel()
		tg := newTarget(t, topic)
		c, later := newFirstCatalogue(t, tg), newCatalogue(t, tg)
		rows := c.addDelivered(3)
		renamed, deleted, untouched := rows[0], rows[1], rows[2]
		const page = 50
		unwritten := later.addDelivered(page + 1)[page]

		es := newCrashPoint(t)
		es.arm <- true
		build := launchReindexer(t, "build", tg, "-elasticsearch", es.URL, "-page-size", strconv.Itoa(page))
		es.waitHeld(t)
		build.kill()
		if d, _ := c.doc(renamed); d.Source["name"] != "Näme" {
			t.Fatalf("the first page holds %v", d.Source)
		}
		if _, found := later.doc(unwritten); found {
			t.Fatal("the killed build had already written everything")
		}
		before := startingOffsets(t, tg)

		end := topicEnd(t)
		c.rename(renamed, "new")
		c.delete(deleted)
		later.rename(unwritten, "new")
		added := later.add()
		waitEvents(t, end, renamed, deleted, unwritten, added)

		reindex(t, done, "build", tg)
		if after := startingOffsets(t, tg); !maps.Equal(after, before) {
			t.Errorf("the second build moved the group's offsets from %v to %v", before, after)
		}
		indexer := start(t, tg)
		waitDrained(t, tg)
		c.waitName(renamed, "new")
		c.expectTombstone(deleted)
		c.waitName(untouched, "Näme")
		later.waitName(unwritten, "new")
		later.waitName(added, "Näme")
		indexer.stop()
	})
}

func TestSwitchChecksTheIndex(t *testing.T) {
	old, next := newTarget(t, topic), newTarget(t, topic)
	next.alias = old.alias
	startFanout(t) // the switch waits for what it has to do
	c := newCatalogue(t, next)
	id := c.addDelivered(1)[0] // or its event would undo the damage below
	for _, tg := range []target{old, next} {
		reindex(t, done, "build", tg)
	}
	oldIndexer := start(t, old) // it also creates the alias
	waitMember(t, old)
	expectAlias(t, old.alias, old.index)
	refuse := func(why string, command string, tg target, flags ...string) {
		t.Helper()
		if out := reindex(t, refused, command, tg, flags...); !strings.Contains(out, why) {
			t.Errorf("the output does not mention %q", why)
		}
		expectAlias(t, old.alias, old.index)
	}

	refuse(next.group, "switch", next) // no indexer
	nextIndexer := start(t, next)
	waitMember(t, next)
	waitDrained(t, next)

	absent := next
	absent.index += "_absent"
	refuse("does not exist", "switch", absent)
	refuse("does not exist", "switch", absent, "-force")
	refuse(old.alias, "build", old)

	c.change(id, "name", "damaged")
	refuse(fmt.Sprintf("%d (name)", id), "switch", next)
	refuse("no_such_slot", "switch", next, "-slot", "no_such_slot") // the check itself fails

	// Nothing but Elasticsearch is needed for this.
	reindex(t, done, "switch", next, "-force", "-dsn", "postgres://127.0.0.1:1/none", "-brokers", "127.0.0.1:1")
	expectAlias(t, old.alias, next.index)
	reindex(t, done, "switch", old)
	expectAlias(t, old.alias, old.index)
	reindex(t, done, "switch", old) // again changes nothing
	expectAlias(t, old.alias, old.index)
	oldIndexer.stop()
	nextIndexer.stop()
}

func TestBuildReportsWhatItCannotIndex(t *testing.T) {
	tg := newTarget(t, topic)
	c := newFirstCatalogue(t, tg)
	good, bad, last := c.add(), c.unused(), c.unused()
	c.insert(bad, "NaN") // Postgres allows it, a number field does not
	c.insert(last, "1.00")
	out := reindex(t, rejected, "build", tg)
	c.delete(bad) // other tests compare all rows
	if !strings.Contains(out, "rejected=1\n") || !strings.Contains(out, fmt.Sprintf("  %d: ", bad)) {
		t.Errorf("the output does not list row %d", bad)
	}
	c.waitIndexed(good, true)
	c.waitIndexed(last, true)
	if _, found := c.doc(bad); found {
		t.Error("the bad row has a document")
	}
	want := 0
	must(t, db.QueryRow(t.Context(), `SELECT count(*) FROM products`).Scan(&want))
	if got := len(documents(t, tg.index)); got != want {
		t.Errorf("%d documents for %d good rows", got, want)
	}

	// Without the offsets, nothing tells which changes the documents miss.
	deleted, err := admin.DeleteGroup(t.Context(), tg.group)
	must(t, errors.Join(err, deleted.Err))
	if out := reindex(t, refused, "build", tg); !strings.Contains(out, tg.group) {
		t.Errorf("the output does not name group %s", tg.group)
	}
	if left, err := admin.FetchOffsets(t.Context(), tg.group); err == nil && len(left[topic]) > 0 {
		t.Errorf("a refused build committed offsets %v", left)
	}
}

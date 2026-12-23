//go:build integration

package test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
)

// None of these tests is parallel, because all fanouts share one consumer group.

func TestNamesChangeUnderLoad(t *testing.T) {
	tg := newTarget(t, topic)
	reindex(t, done, "build", tg)
	changes := startRenamingLoad(t)
	fanouts := []*process{startFanout(t), startFanout(t)}
	indexers := []*process{start(t, tg), start(t, tg)}
	changes.wait(t, 300)
	for range 3 {
		reconcile(t, tg).expectNoFalseAlarm(t)
	}
	changes.wait(t, 300)
	changes.stop()
	if changes.renames < 20 {
		t.Fatalf("only %d renames", changes.renames)
	}
	waitConverged(t, tg)
	reconcile(t, tg).expect(t, inSync, map[string][]string{})
	for _, p := range append(fanouts, indexers...) {
		p.stop()
	}
}

// Every kill leaves a part of the category touched and the change uncommitted.
// Once, another fanout is already waiting to take over.
func TestFanoutKilledRepeatedly(t *testing.T) {
	const size = 3000
	tg := newTarget(t, topic)
	c := newCategory(t, "old", size)
	reindex(t, done, "build", tg)
	indexer := start(t, tg)
	drained := startFanout(t, "-rate", "0")
	waitPassedOn(t)
	drained.stop()
	waitDrained(t, tg) // an event that is indexed later gets the new name anyway

	c.rename("new")
	eventually(t, "the change waits", func() error {
		if fanoutLag(t) == 0 {
			return fmt.Errorf("not yet")
		}
		return nil
	})
	slow := []string{"-rate", "500", "-batch-rows", "50"}
	victim := startFanout(t, slow...)
	for kill, goal := range []int{100, 400, 800} {
		// A new fanout starts over, so its own progress shows only past the goal.
		eventually(t, "progress", func() error {
			if n := c.named(tg, "new"); n < goal {
				return fmt.Errorf("%d documents", n)
			}
			return nil
		})
		var next *process
		if kill == 1 {
			next = startFanout(t, slow...)
			eventually(t, "a second member", func() error {
				groups, err := admin.DescribeGroups(t.Context(), fanoutGroup)
				if err == nil && len(groups[fanoutGroup].Members) != 2 {
					err = fmt.Errorf("%d members", len(groups[fanoutGroup].Members))
				}
				return err
			})
		}
		victim.kill()
		n := c.named(tg, "new")
		t.Logf("kill %d with %d of %d documents renamed", kill, n, size)
		if n == size {
			t.Fatal("the fan-out was already complete")
		}
		if fanoutLag(t) == 0 {
			t.Fatal("the change was committed although products were left")
		}
		if next == nil {
			next = startFanout(t, slow...)
		}
		victim = next
	}
	c.waitNamed(tg, "new", size)
	waitPassedOn(t)
	waitConverged(t, tg)
	victim.stop()
	indexer.stop()
}

// A locked row holds up neither the others nor the application, and is touched in
// the end, whether its holder has changed it or not.
func TestLockedRowIsTouched(t *testing.T) {
	const size = 250 // more than one batch
	tg := newTarget(t, topic)
	c := newCategory(t, "old", size)
	other := newCategory(t, "other", 1)
	reindex(t, done, "build", tg)
	indexer := start(t, tg)
	fanout := startFanout(t)
	waitPassedOn(t)
	waitDrained(t, tg) // an event that is indexed later gets the new name anyway

	hold := func(id int64, sql string, args ...any) pgx.Tx {
		t.Helper()
		tx, err := db.Begin(t.Context())
		must(t, err)
		t.Cleanup(func() { tx.Rollback(context.Background()) }) // fails if it has ended
		_, err = tx.Exec(t.Context(), sql, append([]any{id}, args...)...)
		must(t, err)
		return tx
	}
	last := len(c.products) - 1
	rolledBack := hold(c.products[last], `UPDATE products SET name = 'never' WHERE id = $1`)
	moved := hold(c.products[last-1], `UPDATE products SET category = $2 WHERE id = $1`, other.code)
	c.rename("new")
	c.waitNamed(tg, "new", size-2)
	// Longer than the session with Kafka, which must not end because of a lock.
	time.Sleep(15 * time.Second)
	if n := c.named(tg, "old"); n != 2 {
		t.Errorf("%d documents have the old name, want the 2 locked ones", n)
	}
	if fanoutLag(t) == 0 {
		t.Error("the change was committed while products were locked")
	}
	must(t, moved.Commit(t.Context()))
	must(t, rolledBack.Rollback(t.Context()))
	c.waitNamed(tg, "new", size-1)
	other.waitNamed(tg, "other", 2)
	waitPassedOn(t)
	waitConverged(t, tg)
	fanout.stop()
	if out := fanout.output.String(); strings.Contains(out, "not committed") {
		t.Errorf("fanout lost its place in the group:\n%s", out)
	}
	indexer.stop()
}

// The build has read rows with the old name and holds them back while the category
// is renamed. The subtests are the two orders in which both can reach the index.
func TestCategoryRenamedDuringBuild(t *testing.T) {
	fanout := startFanout(t, "-rate", "0")
	waitPassedOn(t)
	for name, eventFirst := range map[string]bool{
		"the event is indexed before the row that was read": true,
		"the event is indexed after the row that was read":  false,
	} {
		t.Run(name, func(t *testing.T) {
			tg := newTarget(t, topic)
			c := newCategory(t, "old", 3)
			es := newCrashPoint(t)
			es.arm <- false
			// One page, so that the first request holds every row.
			build := launchReindexer(t, "build", tg, "-elasticsearch", es.URL, "-page-size", "100000")
			for body := es.waitHeld(t); !strings.Contains(body, c.code); {
				es.release <- struct{}{}
				es.arm <- false
				body = es.waitHeld(t)
			}
			end := topicEnd(t)
			c.rename("new")
			waitEvents(t, end, c.products...)
			var indexer *process
			if eventFirst {
				indexer = start(t, tg)
				c.waitNamed(tg, "new", 3)
			}
			es.release <- struct{}{}
			expectExit(t, build, done)
			if !eventFirst {
				if n := c.named(tg, "old"); n != 3 {
					t.Fatalf("the build wrote %d documents with the old name, want 3", n)
				}
				indexer = start(t, tg)
				waitMember(t, tg)
			}
			c.waitNamed(tg, "new", 3)
			reindex(t, done, "switch", tg)
			waitConverged(t, tg)
			indexer.stop()
		})
	}
	fanout.stop()
}

func TestSwitchWhileNamesChange(t *testing.T) {
	old, next := newTarget(t, topic), newTarget(t, topic)
	next.alias = old.alias
	fanout := startFanout(t)
	changes := startRenamingLoad(t)
	reindex(t, done, "build", old)
	oldIndexer := start(t, old)
	waitMember(t, old)
	expectAlias(t, old.alias, old.index)
	changes.wait(t, 100)
	reindex(t, done, "build", next)
	nextIndexer := start(t, next)
	waitMember(t, next)
	reindex(t, done, "switch", next)
	expectAlias(t, old.alias, next.index)
	changes.wait(t, 100)
	changes.stop()
	waitConverged(t, next)
	reconcile(t, next).expect(t, inSync, map[string][]string{})
	for _, p := range []*process{fanout, oldIndexer, nextIndexer} {
		p.stop()
	}
}

func TestFanoutSetsMalformedEventsAside(t *testing.T) {
	tg := newTarget(t, topic)
	c := newCategory(t, "old", 1)
	reindex(t, done, "build", tg)
	indexer := start(t, tg)
	fanout := startFanout(t, "-rate", "0")
	waitPassedOn(t)

	dlq := topic + ".dlq"
	before := len(readAll(t, dlq))
	bad := &kgo.Record{Topic: brandTopic, Partition: 0, Key: []byte(`{"code":"it"}`), Value: []byte(`{oops`)}
	send(t, bad, bad)
	// The rest of the batch still counts.
	c.rename("new")
	c.waitNamed(tg, "new", 1)
	waitPassedOn(t)
	var letters []*kgo.Record
	for _, letter := range readAll(t, dlq)[before:] {
		if string(letter.Value) == string(bad.Value) {
			letters = append(letters, letter)
		}
	}
	if len(letters) != 2 {
		t.Fatalf("%d dead letters, want 2", len(letters))
	}
	for _, letter := range letters {
		headers := map[string]string{}
		for _, h := range letter.Headers {
			headers[h.Key] = string(h.Value)
		}
		if string(letter.Key) != string(bad.Key) || headers["error"] == "" || headers["topic"] != brandTopic ||
			headers["partition"] != "0" || headers["offset"] == "" {
			t.Errorf("dead letter with key %s and headers %v", letter.Key, headers)
		}
	}
	if counts := fanout.stop(); counts["dead-lettered"] != 2 {
		t.Errorf("counts %v, want 2 dead-lettered", counts)
	}
	indexer.stop()
}

// Several changes in one batch: each is committed when it is passed on, so that
// the reconciler sees progress and a crash does not repeat them all.
func TestFanoutCommitsAfterEachChange(t *testing.T) {
	const size = 500
	fanout := startFanout(t, "-rate", "0")
	waitPassedOn(t)
	fanout.stop()
	ends := endsOf(t, categoryTopic)
	var keys []string
	for range 4 {
		c := newCategory(t, "old", size)
		c.rename("new")
		c.rename("newer")
		keys = append(keys, fmt.Sprintf(`{"code":%q}`, c.code))
	}
	waitKeys(t, ends, keys...)
	before := fanoutLag(t)
	fanout = startFanout(t, "-rate", "250")
	eventually(t, "a part is committed", func() error {
		if n := fanoutLag(t); n == before {
			return fmt.Errorf("%d changes wait", n)
		}
		return nil
	})
	if fanoutLag(t) == 0 {
		t.Error("all changes were committed at once")
	}
	waitPassedOn(t)
	if counts := fanout.stop(); counts["touched"] > 5*size {
		t.Errorf("counts %v: changes of one category in a batch were not taken together", counts)
	}
}

// Touches must not add to the log while Debezium does not read it.
func TestFanoutPausesWhileSlotIsFull(t *testing.T) {
	slot := strings.ToLower(uniqueName("slot"))
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := db.Exec(t.Context(), sql, args...)
		must(t, err)
	}
	exec(`SELECT pg_create_physical_replication_slot($1, true)`, slot)
	t.Cleanup(func() {
		if _, err := db.Exec(context.Background(), `SELECT pg_drop_replication_slot($1)`, slot); err != nil {
			t.Error(err)
		}
	})
	c := newCategory(t, "old", 1)
	fanout := startFanout(t, "-slot", slot)
	waitPassedOn(t)
	// Each switch uses up a file of 16 MiB, of the 2 GiB that a slot may hold back.
	for range 80 {
		exec(`SELECT pg_create_restore_point('test')`)
		exec(`SELECT pg_switch_wal()`)
	}
	c.rename("new")
	eventually(t, "the pause", func() error {
		if !strings.Contains(fanout.output.String(), "paused") {
			return fmt.Errorf("not yet")
		}
		return nil
	})
	time.Sleep(3 * time.Second)
	if fanoutLag(t) == 0 {
		t.Error("the change was passed on although the slot was full")
	}
	exec(`SELECT pg_replication_slot_advance($1, pg_current_wal_lsn())`, slot)
	waitPassedOn(t)
	if out := fanout.output.String(); !strings.Contains(out, "going on") {
		t.Errorf("no word about the end of the pause:\n%s", out)
	}
	fanout.stop()
}

func TestIndexerRefusesOlderIndex(t *testing.T) {
	t.Parallel()
	tg := newTarget(t, newTopic(t, 1, nil))
	if status, body := request(t, http.MethodPut, "/"+tg.index,
		`{"mappings": {"dynamic": "strict", "properties": {"id": {"type": "long"}, "brand_details": {"properties": {"name": {"type": "text"}}}}}}`); status != http.StatusOK {
		t.Fatalf("%d %s", status, body)
	}
	send(t, event(tg.topic, 1, 100, productRow(1, "one")))
	out, err := start(t, tg).wait()
	if err == nil || !strings.Contains(out, "category_details") || !strings.Contains(out, "brand_details.description") || !strings.Contains(out, "reindexer") {
		t.Errorf("exit error %v, want a refusal that names the fields and the reindexer:\n%s", err, out)
	}
	if committed, _, err := lag(tg); err != nil || committed != 0 {
		t.Errorf("committed %d events (%v), want none", committed, err)
	}
}

// A replica that lags behind would give old names, which nothing corrects.
func TestReplicaIsRefused(t *testing.T) {
	t.Parallel()
	inPostgres := func(script string) string {
		t.Helper()
		return compose(t, "exec", "-T", "-u", "postgres", "postgres", "bash", "-c", script)
	}
	const dir, port = "/tmp/replica", "5433"
	t.Cleanup(func() { inPostgres("pg_ctl -D " + dir + " -m immediate stop; rm -rf " + dir) })
	inPostgres("set -e; rm -rf " + dir + "; pg_basebackup -h 127.0.0.1 -D " + dir + " -c fast; touch " + dir + "/standby.signal; " +
		"pg_ctl -D " + dir + " -o '-p " + port + "' -w -l " + dir + "/log start")
	u, err := url.Parse(databaseURL)
	must(t, err)
	// Its port is not published, so this address only works on Linux.
	u.Host = compose(t, "exec", "-T", "postgres", "hostname", "-i") + ":" + port

	tg := newTarget(t, newTopic(t, 1, nil))
	for _, p := range []*process{start(t, tg, "-dsn", u.String()), launch(t, fanoutBinary, "-dsn", u.String())} {
		if out, err := p.wait(); err == nil || !strings.Contains(out, "standby") {
			t.Errorf("%s: exit error %v, want a refusal:\n%s", p.name, err, out)
		}
	}
}

// An event can be older than the deletion of its category.
func TestDocumentWithoutDetails(t *testing.T) {
	t.Parallel()
	tg := newTarget(t, newTopic(t, 1, nil))
	half := productRow(2, "with a brand")
	half["brand"] = "it"
	zero := productRow(3, "with a value that Postgres cannot hold")
	zero["category"] = "\x00"
	send(t, event(tg.topic, 1, 100, productRow(1, "one")), event(tg.topic, 2, 101, half), event(tg.topic, 3, 102, zero))
	p := start(t, tg)
	waitDrained(t, tg)
	docs := documents(t, tg.alias)
	for id, want := range map[int64][2]bool{1: {false, false}, 2: {false, true}, 3: {false, false}} {
		_, category := docs[id].Source["category_details"]
		_, brand := docs[id].Source["brand_details"]
		if len(docs) != 3 || category != want[0] || brand != want[1] {
			t.Errorf("document %d has category_details: %t, brand_details: %t; want %v", id, category, brand, want)
		}
	}
	details, _ := json.Marshal(docs[2].Source["brand_details"])
	if want := `{"description":"Bränd","name":"Tests \u003cb\u003e"}`; string(details) != want {
		t.Errorf("brand_details %s, want %s", details, want)
	}
	p.stop()
}

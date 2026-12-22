//go:build integration

package test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// The reconciler's documented exit codes.
const (
	inSync       = 0
	differences  = 1
	undetermined = 3
)

// verdict is what one run of the reconciler reported.
type verdict struct {
	code              int
	output            string
	found, unrepaired map[string][]string // listed documents by class
	repaired          int
}

func reconcile(t *testing.T, tg target, flags ...string) verdict {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*patience)
	defer cancel()
	args := append([]string{"-index", tg.index, "-group", tg.group, "-topic", tg.topic}, flags...)
	cmd := exec.CommandContext(ctx, reconcilerBinary, args...)
	cmd.Env = append(os.Environ(), "DATABASE_URL="+databaseURL, "KAFKA_BROKERS="+strings.Join(brokers, ","),
		"ELASTICSEARCH_URL="+elasticsearchURL)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	start := time.Now()
	if err := cmd.Run(); err != nil {
		if _, ok := errors.AsType[*exec.ExitError](err); !ok {
			t.Fatal(err)
		}
	}
	v := verdict{code: cmd.ProcessState.ExitCode(), output: stdout.String() + stderr.String(),
		found: map[string][]string{}, unrepaired: map[string][]string{}}
	t.Logf("reconciler %v took %s, exit code %d:\n%s", flags, time.Since(start).Round(time.Millisecond), v.code, v.output)

	section := map[string][]string{}
	counts := regexp.MustCompile(`([a-z-]+)=(\d+)`)
	for line := range strings.Lines(stdout.String()) {
		title, rest, _ := strings.Cut(strings.TrimRight(line, "\n"), ": ")
		switch {
		case title == "found" || title == "unrepaired":
			section = v.found
			if title == "unrepaired" {
				section = v.unrepaired
			}
			for _, m := range counts.FindAllStringSubmatch(rest, -1) {
				if m[2] != "0" {
					section[m[1]] = nil // the next lines must list them
				}
			}
		case title == "repaired":
			v.repaired, _ = strconv.Atoi(rest)
		case strings.HasPrefix(title, "  ") && rest != "":
			section[strings.TrimSpace(title)] = strings.Split(rest, ", ")
		}
	}
	return v
}

func (v verdict) expect(t *testing.T, code int, found map[string][]string) {
	t.Helper()
	if v.code != code || !reflect.DeepEqual(v.found, found) {
		t.Fatalf("exit code %d, found %v; want %d, %v", v.code, v.found, code, found)
	}
}

// expectNoFalseAlarm allows rows that changed too often to judge.
func (v verdict) expectNoFalseAlarm(t *testing.T) {
	t.Helper()
	if len(v.found) != 0 || v.code != inSync && v.code != undetermined || !strings.Contains(v.output, "unsettled: ") {
		t.Fatalf("exit code %d, found %v; want no differences", v.code, v.found)
	}
}

// catalogue is a set of rows that only one test changes.
type catalogue struct {
	t    *testing.T
	tg   target
	next int64
	ids  []int64
}

func newCatalogue(t *testing.T, tg target) *catalogue {
	c := &catalogue{t: t, tg: tg, next: 1<<54 + time.Now().UnixNano()}
	t.Cleanup(func() {
		if _, err := db.Exec(context.Background(), `DELETE FROM products WHERE id = ANY($1)`, c.ids); err != nil {
			t.Error(err)
		}
	})
	return c
}

// unused returns an id that has no row.
func (c *catalogue) unused() int64 {
	c.next++
	c.ids = append(c.ids, c.next)
	return c.next
}

func (c *catalogue) insert(id int64, price string) {
	c.t.Helper()
	// Two letters in a char(3) column, so that its padding is compared too.
	_, err := db.Exec(c.t.Context(), `
		INSERT INTO products (id, sku, name, description, category, brand, price, currency, attributes)
		VALUES ($1, $2, 'Näme', $3, 'it', 'it', $4::text::numeric, 'US', $5::text::jsonb)`,
		id, fmt.Sprintf("IT-%d", id), strings.Repeat("text ", 1000), price, attributes[1])
	must(c.t, err)
}

func (c *catalogue) add() int64 {
	c.t.Helper()
	id := c.unused()
	c.insert(id, "10.10")
	return id
}

// row returns the row's column values and its version, both empty if it is absent.
func (c *catalogue) row(id int64) (values, version string) {
	c.t.Helper()
	err := db.QueryRow(c.t.Context(), `
		SELECT coalesce(max(to_jsonb(p)::text), ''), coalesce(max(p.xmin::text), '') FROM products p WHERE id = $1`, id).Scan(&values, &version)
	must(c.t, err)
	return values, version
}

// doc returns the document as it is now, without waiting for a refresh.
func (c *catalogue) doc(id int64) (d document, found bool) {
	c.t.Helper()
	status, body := request(c.t, http.MethodGet, fmt.Sprintf("/%s/_doc/%d", c.tg.index, id), "")
	if status == http.StatusNotFound {
		return document{}, false
	}
	var answer struct {
		Version int64          `json:"_version"`
		SeqNo   int64          `json:"_seq_no"`
		Source  map[string]any `json:"_source"`
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	must(c.t, decoder.Decode(&answer))
	return document(answer), true
}

// waitIndexed waits until the document of id is live, or a tombstone.
func (c *catalogue) waitIndexed(id int64, live bool) {
	c.t.Helper()
	eventually(c.t, fmt.Sprintf("document %d, live=%t", id, live), func() error {
		d, found := c.doc(id)
		if !found || (d.Source["deleted"] == nil) != live {
			return fmt.Errorf("found=%t %.200v", found, d.Source)
		}
		return nil
	})
}

// put overwrites a document behind the pipeline's back.
func (c *catalogue) put(docID any, source map[string]any, parameters string) {
	c.t.Helper()
	body, err := json.Marshal(source)
	must(c.t, err)
	if status, answer := request(c.t, http.MethodPut, fmt.Sprintf("/%s/_doc/%v?%s", c.tg.index, docID, parameters), string(body)); status >= 300 {
		c.t.Fatalf("put %v: %d %s", docID, status, answer)
	}
}

func (c *catalogue) change(id int64, field string, value any) {
	c.t.Helper()
	d, _ := c.doc(id)
	d.Source[field] = value
	c.put(id, d.Source, "")
}

func (c *catalogue) remove(id int64) {
	c.t.Helper()
	if status, answer := request(c.t, http.MethodDelete, fmt.Sprintf("/%s/_doc/%d", c.tg.index, id), ""); status != http.StatusOK {
		c.t.Fatalf("remove %d: %d %s", id, status, answer)
	}
}

// snapshot describes the given rows and documents, versions included.
func (c *catalogue) snapshot(ids ...int64) map[int64]string {
	c.t.Helper()
	s := map[int64]string{}
	for _, id := range ids {
		values, version := c.row(id)
		d, found := c.doc(id)
		s[id] = fmt.Sprint(values, version, found, d)
	}
	return s
}

func (c *catalogue) expectTombstone(id int64) {
	c.t.Helper()
	want := map[string]any{"id": json.Number(fmt.Sprint(id)), "deleted": true}
	if d, _ := c.doc(id); !reflect.DeepEqual(d.Source, want) {
		c.t.Errorf("document %d is %v, want a tombstone", id, d.Source)
	}
}

func ids(ids ...int64) []string {
	slices.Sort(ids)
	var s []string
	for _, id := range ids {
		s = append(s, strconv.FormatInt(id, 10))
	}
	return s
}

// TestReconcile must not run beside anything else that writes to the table: a
// row that changes all the time is unsettled, and most steps expect a verdict.
// The step under load makes its own changes. The steps share one index, because
// filling one takes a while.
func TestReconcile(t *testing.T) {
	tg := newTarget(t, topic)
	c := newCatalogue(t, tg)
	healthy := []int64{c.add(), c.add()}
	missing, renamed, renumbered, hidden, deleted := c.add(), c.add(), c.add(), c.add(), c.add()
	p := start(t, tg)
	waitDrained(t, tg)
	for _, id := range append(healthy, missing, renamed, renumbered, hidden, deleted) {
		c.waitIndexed(id, true)
	}
	_, err := db.Exec(t.Context(), `DELETE FROM products WHERE id = $1`, deleted)
	must(t, err)
	c.waitIndexed(deleted, false)

	reconcile(t, tg).expect(t, inSync, map[string][]string{})

	orphan := c.unused()
	t.Run("damage of each kind", func(t *testing.T) {
		c := c.in(t)
		live, _ := c.doc(healthy[0])
		c.remove(missing)
		c.change(renamed, "name", "damaged")
		c.change(renumbered, "id", healthy[1])
		c.put(hidden, map[string]any{"id": hidden, "deleted": true}, "")
		c.put(orphan, live.Source, "") // it claims to be a row that exists
		c.put(deleted, live.Source, "")
		damage := map[string][]string{
			"missing":    ids(missing),
			"tombstoned": ids(hidden),
			"stale":      {fmt.Sprintf("%d (name)", renamed), fmt.Sprintf("%d (id)", renumbered)},
			"orphan":     ids(orphan, deleted),
		}
		slices.Sort(damage["stale"])

		before := c.snapshot(c.ids...)
		check := reconcile(t, tg)
		if after := c.snapshot(c.ids...); !reflect.DeepEqual(after, before) {
			t.Errorf("a check changed something:\n%.3000v\n%.3000v", before, after)
		}
		check.expect(t, differences, damage)

		untouched := c.snapshot(healthy...)
		values := map[int64]string{}
		for _, id := range c.ids {
			values[id], _ = c.row(id)
		}
		v := reconcile(t, tg, "-repair")
		v.expect(t, inSync, damage)
		if v.repaired != 6 || len(v.unrepaired) != 0 {
			t.Errorf("repaired %d, unrepaired %v; want all 6 repaired", v.repaired, v.unrepaired)
		}
		if after := c.snapshot(healthy...); !reflect.DeepEqual(after, untouched) {
			t.Errorf("the repair touched a healthy product:\n%.3000v\n%.3000v", untouched, after)
		}
		for id, before := range values {
			if after, _ := c.row(id); after != before {
				t.Errorf("the repair changed row %d from\n%.2000s to\n%.2000s", id, before, after)
			}
		}
		c.expectTombstone(orphan)
		c.expectTombstone(deleted)
		eventually(t, "alias matches Postgres", func() error { return compareWithPostgres(t, tg.alias) })
		reconcile(t, tg).expect(t, inSync, map[string][]string{})
	})

	t.Run("a repaired orphan can become a row", func(t *testing.T) {
		c := c.in(t)
		c.insert(orphan, "1.00")
		c.waitIndexed(orphan, true)
	})

	t.Run("under load", func(t *testing.T) {
		c := c.in(t)
		// These rows change faster than events arrive, so they always differ.
		// One of them exists only half of the time.
		stopChurn := c.churn(c.add(), c.unused())
		changes := startLoad(t)
		changes.wait(t, 20)
		reconcile(t, tg).expectNoFalseAlarm(t)
		stopChurn()
		for range 2 {
			reconcile(t, tg).expectNoFalseAlarm(t)
		}

		orphan := c.unused()
		live, _ := c.doc(healthy[0])
		c.remove(missing)
		c.change(renamed, "stock", 12345)
		c.put(orphan, live.Source, "")
		v := reconcile(t, tg, "-repair")
		if want := map[string][]string{
			"missing": ids(missing), "stale": {fmt.Sprintf("%d (stock)", renamed)}, "orphan": ids(orphan),
		}; !reflect.DeepEqual(v.found, want) || v.repaired != 3 || len(v.unrepaired) != 0 {
			t.Errorf("found %v, repaired %d, unrepaired %v; want %v, all repaired", v.found, v.repaired, v.unrepaired, want)
		}
		changes.wait(t, 1) // the load was still running
		changes.stop()
		waitConverged(t, tg)
	})

	outer := t
	t.Run("refuses while the pipeline is stuck", func(t *testing.T) {
		c := c.in(t)
		c.change(renamed, "name", "damaged")
		before := c.snapshot(renamed)
		refuse := func(why string, flags ...string) {
			t.Helper()
			v := reconcile(t, tg, append(flags, "-repair", "-settle-timeout", "3s")...)
			if v.code != undetermined || !strings.Contains(v.output, why) {
				t.Errorf("exit code %d, want %d and a message about %s", v.code, undetermined, why)
			}
			if after := c.snapshot(renamed); !reflect.DeepEqual(after, before) {
				t.Errorf("a refused repair changed something:\n%.2000v\n%.2000v", before, after)
			}
		}
		refuse("no_such_slot", "-slot", "no_such_slot")
		p.stop()
		c.add() // an event that nobody reads
		refuse(tg.group)

		p = start(outer, tg) // it outlives this step
		v := reconcile(t, tg, "-repair")
		v.expect(t, inSync, map[string][]string{"stale": {fmt.Sprintf("%d (name)", renamed)}})
	})

	// Last, because this damage cannot be undone.
	t.Run("what cannot be repaired", func(t *testing.T) {
		c := c.in(t)
		ahead := healthy[0]
		live, _ := c.doc(ahead)
		c.put(ahead, live.Source, fmt.Sprintf("version_type=external&version=%d", live.Version+1<<50))
		c.put("not-a-number", live.Source, "")
		c.put("007", live.Source, "")
		refused := c.unused()
		c.insert(refused, "NaN") // Postgres allows it, a number field does not
		before := c.snapshot(ahead)

		v := reconcile(t, tg, "-repair")
		_, err := db.Exec(t.Context(), `DELETE FROM products WHERE id = $1`, refused) // other tests compare all rows
		must(t, err)
		want := map[string][]string{
			"version-ahead": ids(ahead),
			"foreign-id":    {`"007"`, `"not-a-number"`},
			"missing":       ids(refused),
		}
		for _, listed := range []map[string][]string{v.found, v.unrepaired} {
			slices.Sort(listed["foreign-id"])
		}
		v.expect(t, differences, want)
		if v.repaired != 0 || !maps.EqualFunc(v.unrepaired, want, slices.Equal) {
			t.Errorf("repaired %d, unrepaired %v; want none, %v", v.repaired, v.unrepaired, want)
		}
		if after := c.snapshot(ahead); !reflect.DeepEqual(after, before) {
			t.Errorf("the repair changed a document whose version is ahead:\n%.2000v\n%.2000v", before, after)
		}
	})
	p.stop()
}

// in returns the catalogue for use in a subtest. The rows live on after it.
func (c *catalogue) in(t *testing.T) *catalogue {
	outer := c
	inner := *outer
	inner.t = t
	t.Cleanup(func() { outer.next, outer.ids = inner.next, inner.ids })
	return &inner
}

// churn updates one row and inserts and deletes another, without pause until
// the returned function is called.
func (c *catalogue) churn(updated, flickering int64) (stop func()) {
	ctx, cancel := context.WithCancel(c.t.Context())
	done := make(chan error, 1)
	go func() {
		for n := 0; ctx.Err() == nil; n++ {
			if _, err := db.Exec(context.Background(), `UPDATE products SET stock = $2 WHERE id = $1`, updated, n); err != nil {
				done <- err
				return
			}
			sql := `INSERT INTO products (id, sku, name, description, category, brand, price)
				VALUES ($1::bigint, 'IT-' || $1::text, '', '', '', '', 1)`
			if n%2 == 1 {
				sql = `DELETE FROM products WHERE id = $1`
			}
			if _, err := db.Exec(context.Background(), sql, flickering); err != nil {
				done <- err
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		done <- nil
	}()
	stop = func() {
		cancel()
		if err := <-done; err != nil {
			c.t.Errorf("churn: %v", err)
		}
		done <- nil
	}
	c.t.Cleanup(stop)
	return stop
}

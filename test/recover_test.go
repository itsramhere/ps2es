//go:build faults

package test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// These tests make Postgres drop log that Debezium has not read. "make recover" has
// to bring the index in step again.

const (
	setupScript = "../deploy/setup-cdc.sh"
	hint        = "make recover"
)

var connectorURL = "http://127.0.0.1:" + env("CONNECT_PORT", "8083") + "/connectors/products-connector"

// cdc is what an interrupted recovery leaves behind.
type cdc struct {
	slot      string // its wal_status, or "missing"
	connector string // its state
	mode      string // the connector's snapshot.mode
	offsets   int    // how many the connector has stored
}

func cdcState(t *testing.T) cdc {
	t.Helper()
	about := func(path string, answer any) {
		t.Helper()
		// For some milliseconds after a connector stops or starts, Connect refuses to answer.
		eventually(t, "Connect answers "+path, func() error {
			resp, err := web.Get(connectorURL + path)
			must(t, err)
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			must(t, err)
			if bytes.Contains(body, []byte("a rebalance is expected")) {
				return fmt.Errorf("%s: %s", resp.Status, body)
			}
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("%s: %s %s", path, resp.Status, body)
			}
			return json.Unmarshal(body, answer)
		})
	}
	var status struct {
		Connector struct{ State string }
	}
	var config map[string]string
	var stored struct{ Offsets []any }
	about("/status", &status)
	about("/config", &config)
	about("/offsets", &stored)
	return cdc{slot: slotStatus(t), connector: status.Connector.State, mode: config["snapshot.mode"], offsets: len(stored.Offsets)}
}

func slotStatus(t *testing.T) (status string) {
	t.Helper()
	must(t, db.QueryRow(t.Context(), `
		SELECT coalesce(max(wal_status), 'missing') FROM pg_replication_slots WHERE slot_name = 'debezium_products'`).Scan(&status))
	return status
}

// command runs something of the operator's.
func command(t *testing.T, name string, args ...string) (output string, err error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Minute)
	defer cancel()
	started := time.Now()
	out, err := exec.CommandContext(ctx, name, args...).CombinedOutput()
	t.Logf("%s %v took %s: %v\n%s", name, args, time.Since(started).Round(time.Second), err, out)
	return string(out), err
}

// recoverIndex runs "make recover". Rows of a load can change too often to judge. That
// is a failure for make, but not a difference, and settled is then false.
func recoverIndex(t *testing.T, tg target) (settled bool) {
	t.Helper()
	out, err := command(t, "make", "-C", "..", "recover",
		fmt.Sprintf("ARGS=-index %s -group %s -topic %s", tg.index, tg.group, tg.topic))
	if err != nil && !strings.Contains(out, "unsettled rows kept changing") {
		t.Fatalf("make recover: %v", err)
	}
	if s := cdcState(t); s.slot != "reserved" || s.connector != "RUNNING" || s.mode != "initial" {
		t.Errorf("after the recovery: %+v", s)
	}
	return err == nil
}

// expectRefusal requires that a command fails at once and says what to do.
func expectRefusal(t *testing.T, name string, args ...string) {
	t.Helper()
	started := time.Now()
	out, err := command(t, name, args...)
	if err == nil || !strings.Contains(out, hint) || time.Since(started) > 20*time.Second {
		t.Errorf("exit error %v after %s, want a quick failure that names %q", err, time.Since(started), hint)
	}
}

// copies counts the categories that Debezium has read from the table, not from the log.
func copies(t *testing.T) int {
	t.Helper()
	n := 0
	for _, r := range readAll(t, categoryTopic) {
		if bytes.Contains(r.Value, []byte(`"op":"r"`)) {
			n++
		}
	}
	return n
}

// gap holds products that changed while nobody read the log.
type gap struct {
	*category
	tg                      target
	added, changed, deleted int64
	copies                  int
}

// openGap stops Debezium, changes a category and its products in every way, and then
// calls lose, which takes the log away. Debezium runs again afterwards, but without
// a slot that it can use. Whatever happens to the test, the stack gets one in the end.
func openGap(t *testing.T, tg target, changes *load, lose func()) *gap {
	t.Helper()
	g := &gap{category: newCategory(t, "old", 5), tg: tg, copies: copies(t)}
	g.changed, g.deleted = g.products[0], g.products[1]
	g.added = slices.Max(g.products) + 1
	g.waitNamed(tg, "old", 5)
	waitDrained(t, tg)

	// Kafka never hears of the rows deleted in the gap. Later tests replay the topic.
	t.Cleanup(func() {
		changes.mu.Lock()
		deleted := append(slices.Clone(changes.deleted), g.deleted)
		changes.mu.Unlock()
		var lsn int64
		must(t, db.QueryRow(context.Background(), `SELECT (pg_current_wal_lsn() - '0/0')::bigint`).Scan(&lsn))
		var events []*kgo.Record
		for _, id := range deleted {
			events = append(events, event(topic, id, lsn, nil))
		}
		must(t, kafka.ProduceSync(context.Background(), events...).FirstErr())
	})
	t.Cleanup(func() {
		if _, err := command(t, setupScript, "--recover"); err != nil {
			t.Errorf("the stack is left without a working replication slot: %v", err)
		}
	})
	takeDown(t, "stop", "connect")
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := db.Exec(t.Context(), sql, args...)
		must(t, err)
	}
	exec(`UPDATE products SET name = 'changed' WHERE id = $1`, g.changed)
	exec(`DELETE FROM products WHERE id = $1`, g.deleted)
	exec(`INSERT INTO products (id, sku, name, description, category, brand, price)
		VALUES ($1, $2 || '-added', 'n', 'd', $2, 'it', 1)`, g.added, g.code)
	g.rename("new")
	changes.wait(t, 100)
	lose()
	return g
}

// loseSlot writes more log than the slot may hold back.
func loseSlot(t *testing.T) {
	t.Helper()
	fillLog(t, 140)
	_, err := db.Exec(t.Context(), `CHECKPOINT`)
	must(t, err)
	if s := slotStatus(t); s != "lost" {
		t.Fatalf("the slot is %s, want it lost", s)
	}
}

// wrong lists in which ways the index differs from the gap's products.
func (g *gap) wrong() []string {
	g.t.Helper()
	docs := documents(g.t, g.tg.alias)
	var ways []string
	if _, found := docs[g.added]; !found {
		ways = append(ways, "missing")
	}
	if docs[g.changed].Source["name"] != "changed" {
		ways = append(ways, "stale")
	}
	if _, found := docs[g.deleted]; found {
		ways = append(ways, "orphan")
	}
	if g.named(g.tg, "old") > 0 {
		ways = append(ways, "old category name")
	}
	return ways
}

// expectOpen requires that the index is wrong in every way before the recovery, so
// that a test cannot pass without one.
func (g *gap) expectOpen() {
	g.t.Helper()
	waitDrained(g.t, g.tg)
	if want, got := []string{"missing", "stale", "orphan", "old category name"}, g.wrong(); !reflect.DeepEqual(got, want) {
		g.t.Fatalf("before the recovery the index is wrong in the ways %q, want %q", got, want)
	}
}

func (g *gap) expectClosed() {
	g.t.Helper()
	if got := g.wrong(); len(got) != 0 {
		g.t.Errorf("after the recovery the index is still wrong in the ways %q", got)
	}
	if n := copies(g.t) - g.copies; n != 0 {
		g.t.Errorf("Debezium copied the tables again, %d categories among them", n)
	}
}

func TestLostSlotIsRecovered(t *testing.T) {
	tg, changes, p := underLoad(t)
	g := openGap(t, tg, changes, func() { loseSlot(t) })
	waitAlert(t, "firing", `alertname="ReplicationSlotLost"`)
	bring(t, "connect")
	expectRefusal(t, "make", "-C", "..", "up")
	g.expectOpen()
	before := changes.count()
	recoverIndex(t, tg)
	g.expectClosed()
	if n := changes.count() - before; n < 100 {
		t.Errorf("only %d changes during the recovery", n)
	}
	waitMetric(t, `absent(ALERTS{alertname="ReplicationSlotLost"})`)
	finish(t, tg, changes)
	mustRun(t, p)
}

// Without a load, nothing is unsettled, and Debezium has only heartbeats to read.
func TestMissingSlotIsRecovered(t *testing.T) {
	tg, changes, p := underLoad(t)
	g := openGap(t, tg, changes, func() {
		_, err := db.Exec(t.Context(), `SELECT pg_drop_replication_slot('debezium_products')`)
		must(t, err)
	})
	changes.stop()
	bring(t, "connect")
	expectRefusal(t, "make", "-C", "..", "up")
	g.expectOpen()
	if !recoverIndex(t, tg) {
		t.Error("make recover failed although no row changed")
	}
	g.expectClosed()
	reconcile(t, tg).expect(t, inSync, map[string][]string{})
	g.rename("newer")
	g.waitNamed(tg, "newer", 5) // later changes arrive as usual
	mustRun(t, p)
	mustRun(t, changes.fanout)
}

// Each run gets one step further than the last one, and is then killed.
func TestRecoveryKilledRepeatedly(t *testing.T) {
	tg, changes, p := underLoad(t)
	g := openGap(t, tg, changes, func() { loseSlot(t) })
	bring(t, "connect")
	for _, point := range []struct {
		name    string
		reached func(cdc) bool
		refused bool // by "make up", which would otherwise hide the gap
	}{
		{"the connector is stopped", func(s cdc) bool { return s.connector == "STOPPED" }, true},
		{"the slot is dropped", func(s cdc) bool { return s.slot == "missing" }, true},
		{"the offsets are deleted", func(s cdc) bool { return s.offsets == 0 }, true},
		{"the new slot is there", func(s cdc) bool { return s.slot == "reserved" && s.mode == "no_data" }, true},
		{"the settings are back", func(s cdc) bool { return s.slot == "reserved" && s.mode == "initial" }, false},
	} {
		if s := cdcState(t); point.reached(s) {
			// Postgres finishes a statement whose client was killed.
			t.Logf("the last run got as far as this: %s: %+v", point.name, s)
			continue
		}
		cmd := exec.Command(setupScript, "--recover")
		var out output
		cmd.Stdout, cmd.Stderr = &out, &out
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true} // to kill what it has started, too
		must(t, cmd.Start())
		ended := make(chan error, 1)
		go func() { ended <- cmd.Wait() }()
		kill := func() { _ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) } // fails if it has ended
		t.Cleanup(kill)
		// The script takes most of a minute to go through the topics first.
		within(t, 3*time.Minute, point.name, func() error {
			for range 50 { // the steps follow each other quickly
				select {
				case err := <-ended:
					t.Fatalf("the script ended before %s: %v\n%s", point.name, err, out.String())
				default:
				}
				if point.reached(cdcState(t)) {
					return nil
				}
			}
			return errors.New("not yet")
		})
		kill()
		<-ended
		t.Logf("killed when %s: %+v", point.name, cdcState(t))
		if point.refused {
			expectRefusal(t, setupScript)
		}
	}
	g.expectOpen()
	recoverIndex(t, tg)
	g.expectClosed()
	finish(t, tg, changes)
	mustRun(t, p)
}

func TestRecoveryOfHealthyPipeline(t *testing.T) {
	tg, changes, p := underLoad(t)
	finish(t, tg, changes)
	const reader = `SELECT active_pid FROM pg_replication_slots WHERE slot_name = 'debezium_products'`
	var before, after int
	must(t, db.QueryRow(t.Context(), reader).Scan(&before))
	docs := documents(t, tg.index)
	if !recoverIndex(t, tg) {
		t.Error("make recover failed although no row changed")
	}
	must(t, db.QueryRow(t.Context(), reader).Scan(&after))
	if after != before {
		t.Error("Debezium lost its connection to the slot")
	}
	if now := documents(t, tg.index); !reflect.DeepEqual(now, docs) {
		t.Errorf("the recovery wrote documents, of which there are %d, %d before", len(now), len(docs))
	}
	mustRun(t, p)
}

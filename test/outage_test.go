//go:build faults || cluster || apps

// What the tests that take parts of the stack away have in common.

package test

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os/exec"
	"strings"
	"testing"
	"time"
)

var prometheusURL = "http://127.0.0.1:" + env("PROMETHEUS_PORT", "9090")

// bring starts a service if necessary and waits until it is healthy.
func bring(t *testing.T, service string) {
	t.Helper()
	compose(t, "start", service)
	// A killed Elasticsearch first replays its log, which can take a minute.
	within(t, 5*time.Minute, service+" is healthy", func() error {
		out, err := exec.Command("docker", "inspect", "-f", "{{.State.Health.Status}}", compose(t, "ps", "-aq", service)).Output()
		if status := strings.TrimSpace(string(out)); err != nil || status != "healthy" {
			return fmt.Errorf("%s %v", status, err)
		}
		return nil
	})
}

// slotActive reports whether Debezium reads its slot.
func slotActive(t *testing.T) error {
	var active bool
	if err := db.QueryRow(t.Context(), `SELECT active FROM pg_replication_slots WHERE slot_name = 'debezium_products'`).Scan(&active); err != nil {
		return err
	}
	if !active {
		return fmt.Errorf("the slot is not active")
	}
	return nil
}

// underLoad prepares what every fault needs: changes that never stop, a fanout that
// passes the changes of names on, and an indexer that keeps up with them all and that
// Prometheus sees.
func underLoad(t *testing.T, flags ...string) (target, *load, *process) {
	t.Helper()
	tg := newTarget(t, topic)
	changes := startToughLoad(t, longLoad)
	changes.fanout = startFanout(t)
	// Much faster than a replay of the topic, which grows with every test.
	if out, err := launch(t, reindexerBinary, append([]string{"build"}, tg.flags()...)...).wait(); err != nil {
		t.Fatalf("build the index: %v\n%s", err, out)
	}
	p := startVisible(t, tg, flags...)
	waitDrained(t, tg)
	changes.wait(t, 100)
	return tg, changes, p
}

func startVisible(t *testing.T, tg target, flags ...string) *process {
	t.Helper()
	return start(t, tg, append([]string{"-metrics", "127.0.0.1:9101-9104"}, flags...)...)
}

// finish ends the load and requires that no change was lost, by the tests' own
// comparison and by the reconciler.
func finish(t *testing.T, tg target, changes *load) {
	t.Helper()
	changes.wait(t, 100) // the pipeline also works after the fault
	changes.stop()
	started := time.Now()
	waitConverged(t, tg)
	t.Logf("in step %s after the last of %d changes", time.Since(started).Round(time.Millisecond), changes.count())
	reconcile(t, tg).expect(t, inSync, map[string][]string{})
	mustRun(t, changes.fanout)
}

// Debezium has read a change and not yet handed it to Kafka. The reconciler must not take
// it for a difference, however long that lasts and however quiet everything is.
func TestStuckDebeziumIsNoDifference(t *testing.T) {
	tg := newTarget(t, topic)
	category := newCategory(t, "old", 1)
	if out, err := launch(t, reindexerBinary, append([]string{"build"}, tg.flags()...)...).wait(); err != nil {
		t.Fatalf("build the index: %v\n%s", err, out)
	}
	start(t, tg)
	startFanout(t)
	waitConverged(t, tg)
	compose(t, "pause", "connect")
	frozen := true
	unfreeze := func() {
		if frozen {
			frozen = false
			compose(t, "unpause", "connect")
		}
	}
	t.Cleanup(unfreeze)
	_, err := db.Exec(t.Context(), `UPDATE products SET name = 'changed' WHERE id = $1`, category.products[0])
	must(t, err)
	var changed int64
	must(t, db.QueryRow(t.Context(), `SELECT (pg_current_wal_insert_lsn() - '0/0')::bigint`).Scan(&changed))
	eventually(t, "Postgres has sent the change", func() error {
		var sent bool
		err := db.QueryRow(t.Context(), `SELECT (w.sent_lsn - '0/0')::bigint >= $1 FROM pg_replication_slots s
			JOIN pg_stat_replication w ON w.pid = s.active_pid WHERE s.slot_name = 'debezium_products'`, changed).Scan(&sent)
		if err == nil && !sent {
			err = errors.New("not yet")
		}
		return err
	})
	v := reconcile(t, tg, "-settle-timeout", "10s")
	if v.code != undetermined || len(v.found) != 0 || !strings.Contains(v.output, "is the connector running?") {
		t.Errorf("exit code %d, want %d and a message about the connector:\n%s", v.code, undetermined, v.output)
	}
	unfreeze()
	waitConverged(t, tg)
	reconcile(t, tg).expect(t, inSync, map[string][]string{})
}

func query(t *testing.T, promql string) (value float64, found bool) {
	t.Helper()
	resp, err := web.Get(prometheusURL + "/api/v1/query?query=" + url.QueryEscape(promql))
	must(t, err)
	defer resp.Body.Close()
	var answer struct {
		Data struct {
			Result []struct {
				Value [2]any
			}
		}
	}
	must(t, json.NewDecoder(resp.Body).Decode(&answer))
	if len(answer.Data.Result) == 0 {
		return 0, false
	}
	_, err = fmt.Sscan(answer.Data.Result[0].Value[1].(string), &value)
	must(t, err)
	return value, true
}

// waitMetric waits until the query gives a result. An alert can take a minute and
// a half: its condition has to be seen, and then to last.
func waitMetric(t *testing.T, promql string) float64 {
	t.Helper()
	var value float64
	within(t, 2*time.Minute, promql, func() (err error) {
		var found bool
		if value, found = query(t, promql); !found {
			err = fmt.Errorf("no result")
		}
		return err
	})
	return value
}

// waitAlert waits until an alert with these labels is in this state: "pending",
// which is the condition alone, or "firing".
func waitAlert(t *testing.T, state, labels string) {
	t.Helper()
	waitMetric(t, fmt.Sprintf(`ALERTS{alertstate=%q, %s}`, state, labels))
	t.Logf("alert is %s: %s", state, labels)
}

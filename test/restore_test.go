//go:build restore

// These tests need "make up SECURE=1 BACKUP_DIR=...". They bring the stack back to an earlier
// moment, and leave it with another index than before.
package test

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// moment is a state of the tables that is no longer the present one.
type moment struct{ at, tables string }

// pastMoment changes rows, makes a backup in between, remembers the state, and then changes,
// deletes and adds rows. The index follows all of it.
func pastMoment(t *testing.T) moment {
	t.Helper()
	before := startToughLoad(t, longLoad)
	before.wait(t, 300)
	mustMake(t, "backup")
	before.wait(t, 300)
	before.stop()
	past := moment{tables: fingerprint(t)}
	must(t, db.QueryRow(t.Context(), `SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US') || ' UTC'`).Scan(&past.at))

	time.Sleep(1100 * time.Millisecond)
	_, err := db.Exec(t.Context(), `UPDATE products SET name = 'after the moment' WHERE id % 3 = 0`)
	must(t, err)
	_, err = db.Exec(t.Context(), `DELETE FROM products WHERE id % 7 = 0`)
	must(t, err)
	after := startToughLoad(t, longLoad)
	after.wait(t, 300)
	after.stop()
	waitPassedOn(t)
	waitConverged(t, maintained(t))
	if fingerprint(t) == past.tables {
		t.Fatal("nothing changed after the moment")
	}
	return past
}

// expectRestored requires the tables of the moment, an index that matches them, and that
// changes reach searches again.
func expectRestored(t *testing.T, past moment) {
	t.Helper()
	if got := fingerprint(t); got != past.tables {
		t.Errorf("the tables are %s, want %s", got, past.tables)
	}
	tg := maintained(t)
	waitConverged(t, tg)
	mustMake(t, "reconcile", "ARGS=")
	// Also of rows that the old index knew at a higher version.
	_, err := db.Exec(t.Context(), `UPDATE products SET name = 'after the restore' WHERE id % 3 = 0`)
	must(t, err)
	changes := startToughLoad(t, longLoad)
	changes.wait(t, 200)
	changes.stop()
	waitPassedOn(t)
	waitConverged(t, tg)
	mustMake(t, "reconcile", "ARGS=")
}

// Postgres alone goes back. Nothing may hide that, and "make restore" has to put it right.
func TestRestoreOfPostgresAloneIsNotEnough(t *testing.T) {
	past := pastMoment(t)
	old := maintained(t)

	compose(t, "--profile", "*", "stop", "indexer", "fanout", "backup", "connect", "postgres")
	data := func(args ...string) string {
		t.Helper()
		return compose(t, append([]string{"run", "--rm", "--no-deps", "-T", "-u", "root", "--entrypoint", "bash", "postgres",
			"/usr/local/bin/restore-data.sh"}, args...)...)
	}
	backup, moment, _ := strings.Cut(data("choose", past.at), "\n")
	data("apply", "byhand"+strconv.FormatInt(time.Now().Unix(), 10), backup, moment)
	compose(t, "up", "-d", "--no-deps", "--wait", "postgres")
	compose(t, "start", "connect")
	within(t, 2*time.Minute, "the end of the recovery", func() error {
		var recovering bool
		if err := db.QueryRow(t.Context(), `SELECT pg_is_in_recovery()`).Scan(&recovering); err != nil || recovering {
			return fmt.Errorf("recovering %v, %v", recovering, err)
		}
		return nil
	})
	if got := fingerprint(t); got != past.tables {
		t.Errorf("the tables are %s, want %s", got, past.tables)
	}
	within(t, 2*time.Minute, "a refusal", func() error {
		out, err := command(t, "make", "-C", "..", "up", "APPS=")
		if err == nil {
			t.Fatal("the stack goes on as if nothing had happened")
		}
		if !strings.Contains(out, "make recover") {
			return fmt.Errorf("another error: %s", out)
		}
		return nil
	})

	// The hint is for a lost slot. Here it cannot help: the index has versions from the future.
	if _, err := command(t, "make", "-C", "..", "recover", "ARGS="); err == nil {
		t.Error("make recover says that the index is right")
	}
	compose(t, "--profile", "apps", "start", "indexer", "fanout")
	_, err := db.Exec(t.Context(), `UPDATE products SET stock = stock + 1 WHERE id % 3 = 0`)
	must(t, err)
	waitDrained(t, old)
	time.Sleep(5 * time.Second)
	waitDrained(t, old)
	if err := compareWithPostgres(t, old.alias); err == nil {
		t.Error("the index is right without a new one, so this test proves nothing")
	} else {
		t.Logf("the index stays wrong although every change was read: %.300v", err)
	}

	mustMake(t, "restore", "YES=1", "TIME="+past.at)
	expectRestored(t, past)
}

func TestRestoreKilledInEveryStep(t *testing.T) {
	past := pastMoment(t)
	for step := 1; step <= 8; step++ {
		if makeUntil(t, step, "restore", "YES=1", "TIME="+past.at) && step < 8 {
			t.Fatalf("the restore ended before it was killed in step %d", step)
		}
	}
	if _, err := os.Stat("../deploy/.restore"); err == nil {
		makeUntil(t, 0, "restore", "YES=1", "TIME="+past.at)
	}
	expectRestored(t, past)
}

// A restore leaves backups behind that are newer than its moment. They do not lead to the present
// state, so the next restore must not take one.
func TestRestoreAfterRestore(t *testing.T) {
	past := pastMoment(t)
	mustMake(t, "backup")
	mustMake(t, "restore", "YES=1", "TIME="+past.at)
	expectRestored(t, past)

	// As if the machine were lost before the restore had made its own backup.
	compose(t, "exec", "-T", "-u", "postgres", "postgres", "bash", "-c", `cd "/backup/$(psql -tAc 'SELECT system_identifier FROM pg_control_system()')/base" && rm -r "$(ls | tail -1)"`)
	present := moment{tables: fingerprint(t)}
	mustMake(t, "restore", "YES=1", "TIME=")
	expectRestored(t, present)
}
